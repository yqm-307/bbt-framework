/**
 * @file DiagnosticCorrelator.cc
 * @brief 仅以进程内标识及单调时间区间连接各层的值记录。
 */
#include <bbt/framework/ext/DiagnosticCorrelator.hpp>

#include <algorithm>
#include <iterator>
#include <map>
#include <new>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>

namespace bbt::framework::ext::diagnostics {
namespace {

namespace co = bbt::co::diagnostics;
namespace infra = bbt::infra::diagnostics;
namespace fw = bbt::framework::diagnostics;
using Clock = std::chrono::steady_clock;
using Id = std::uint64_t;
using LockKey = std::pair<Id, Id>;
using SharedKey = std::tuple<infra::RelationKind, Id, Id>;

constexpr std::size_t kMaxItems = 100;
constexpr std::chrono::milliseconds kMaxTimeout{100};

struct Interval {
    Id start{0};
    Id end{0};
};

bool Overlaps(Interval a, Interval b) {
    return a.start != 0 && b.start != 0 && a.start <= b.end && b.start <= a.end;
}

template <class Record>
struct Relation {
    const Record* record{nullptr};
    Interval interval;
    bool active{false};
};

template <class Snapshot, class Visit>
void VisitRelations(const Snapshot& snapshot, Visit visit) {
    using Record = typename decltype(snapshot.active_relations)::value_type;
    for (const auto& record : snapshot.active_relations) {
        visit(Relation<Record>{&record, {record.start_ns, std::max(record.updated_ns, snapshot.snapshot_ns)}, true});
    }
    for (const auto& record : snapshot.recent_events) {
        visit(Relation<Record>{&record, {record.start_ns, record.updated_ns}, false});
    }
}

template <class Control, class Snapshot>
bool CanUse(const Control& control, const Snapshot& snapshot) {
    using Status = decltype(snapshot.status);
    return control.compiled && control.enabled && snapshot.status == Status::Ok &&
           (control.generation == 0 || snapshot.generation == 0 || control.generation == snapshot.generation);
}

template <class Control, class... Snapshots>
void AddLayer(CorrelatedReport& report, Layer layer, const Control& control, const Snapshots&... snapshots) {
    LayerAvailability info{};
    info.layer = layer;
    info.compiled = control.compiled;
    info.enabled = control.enabled;
    info.expired = control.expired;
    info.generation = control.generation;
    info.dropped_total = std::max({control.dropped_total, snapshots.dropped_total...});
    info.timed_out = (snapshots.timed_out || ...);
    info.partial = (snapshots.partial || ...) || info.timed_out;
    const bool busy = ((snapshots.status == decltype(snapshots.status)::Busy) || ...);
    if (!info.compiled) {
        info.gap_reason = LayerGapReason::NotCompiled;
    } else if (info.timed_out) {
        info.gap_reason = LayerGapReason::TimedOut;
    } else if (!info.enabled) {
        info.gap_reason = LayerGapReason::Disabled;
    } else if (busy) {
        info.gap_reason = LayerGapReason::Busy;
    } else if (info.partial || !(CanUse(control, snapshots) && ...)) {
        info.gap_reason = LayerGapReason::Partial;
        info.partial = true;
    }
    if (info.gap_reason) {
        report.missing_layers.push_back(layer);
        report.partial = true;
    }
    report.timed_out |= info.timed_out;
    report.layers.push_back(info);
}

template <class T, class U>
bool Append(std::vector<T>& items, U&& item, std::size_t limit, CorrelatedReport& report) {
    if (items.size() >= limit) {
        report.partial = true;
        return false;
    }
    items.push_back(std::forward<U>(item));
    return true;
}

bool MatchId(Id filter, Id value) {
    return filter == 0 || filter == value;
}

bool MatchService(const CorrelateQuery& query, std::string_view name, Id generation, std::string_view actor) {
    return (query.service_name.empty() || query.service_name == name) && MatchId(query.service_generation, generation) &&
           (query.actor_key.empty() || query.actor_key == actor);
}

template <class Record>
bool MatchLock(const CorrelateQuery& query, const Record& record) {
    return MatchId(query.lock_resource_id, record.resource_id) && MatchId(query.lock_resource_gen, record.resource_gen);
}

Interval WaitInterval(const co::ActiveWaitRecord& wait, Id snapshot_ns) {
    return {wait.start_ns, snapshot_ns != 0 ? snapshot_ns : wait.start_ns};
}

using FwRelation = Relation<fw::RelationRecord>;
using InfraRelation = Relation<infra::RelationRecord>;

struct AttemptEvidence {
    Id id{0};
    FwRelation handoff;
    FwRelation dispatch;
    FwRelation scope;
    InfraRelation inbound;

    FwRelation Execution() const {
        if (scope.record)
            return scope;
        if (!dispatch.record || dispatch.record->exec_coroutine_id == 0)
            return {};
        auto execution = dispatch;
        const auto queued_ns = execution.record->queue_wait_ns;
        if (execution.interval.end >= execution.interval.start && queued_ns <= execution.interval.end - execution.interval.start)
            execution.interval.start += queued_ns;
        return execution;
    }

    bool IsActive() const { return handoff.active || dispatch.active || scope.active || inbound.active; }
};

template <class Record>
void PreferRelation(Relation<Record>& current, Relation<Record> candidate) {
    if (!current.record || (candidate.active && !current.active))
        current = candidate;
}

/**
 * Infra 未写出标识时，不合并不同入站尝试；零标识的作用域仅可由唯一的执行区间佐证。
 */
void BindUnkeyedScopes(std::vector<AttemptEvidence>& attempts, const std::vector<FwRelation>& scopes) {
    for (auto scope : scopes) {
        const auto& binding = *scope.record;
        AttemptEvidence* owner = nullptr;
        for (auto& attempt : attempts) {
            if (attempt.id != 0 || !attempt.dispatch.record || binding.exec_coroutine_id == 0)
                continue;
            const auto& dispatch = *attempt.dispatch.record;
            if (dispatch.exec_coroutine_id != binding.exec_coroutine_id || dispatch.entity_generation != binding.entity_generation ||
                std::string_view(dispatch.entity_id) != binding.entity_id || std::string_view(dispatch.actor_key) != binding.actor_key ||
                !Overlaps(attempt.dispatch.interval, scope.interval))
                continue;
            if (owner) {
                owner = nullptr;
                break;
            }
            owner = &attempt;
        }
        if (owner && !owner->scope.record) {
            owner->scope = scope;
        } else {
            attempts.emplace_back().scope = scope;
        }
    }
}

struct Evidence {
    explicit Evidence(const LayerSnapshots& snapshots)
        : waits(CanUse(snapshots.coroutine_status, snapshots.coroutine_waits) ? &snapshots.coroutine_waits : nullptr),
          analysis(CanUse(snapshots.coroutine_status, snapshots.coroutine_analysis) ? &snapshots.coroutine_analysis : nullptr),
          fw_relations(CanUse(snapshots.framework_status, snapshots.framework_relations) ? &snapshots.framework_relations : nullptr) {
        std::map<Id, std::size_t> by_attempt;
        const auto attempt_for = [&](Id id) -> AttemptEvidence& {
            if (id == 0)
                return attempts.emplace_back();
            const auto [it, inserted] = by_attempt.try_emplace(id, attempts.size());
            if (inserted)
                attempts.emplace_back().id = id;
            return attempts[it->second];
        };
        std::vector<FwRelation> unkeyed_scopes;
        if (fw_relations) {
            VisitRelations(*fw_relations, [&](FwRelation relation) {
                const auto id = relation.record->local_attempt_id;
                switch (relation.record->kind) {
                case fw::RelationKind::InboundHandoff:
                    PreferRelation(attempt_for(id).handoff, relation);
                    break;
                case fw::RelationKind::InboundDispatch:
                    PreferRelation(attempt_for(id).dispatch, relation);
                    break;
                case fw::RelationKind::RequestScopeBinding:
                    if (id == 0)
                        unkeyed_scopes.push_back(relation);
                    else
                        PreferRelation(attempt_for(id).scope, relation);
                    break;
                case fw::RelationKind::ComponentBorrow:
                    borrows.push_back(relation);
                    break;
                default:
                    break;
                }
            });
            BindUnkeyedScopes(attempts, unkeyed_scopes);
        }
        if (CanUse(snapshots.infra_status, snapshots.infra_relations)) {
            const auto overlaps_any_fw = [](const AttemptEvidence& attempt, Interval interval) {
                return (attempt.handoff.record && Overlaps(attempt.handoff.interval, interval)) ||
                       (attempt.dispatch.record && Overlaps(attempt.dispatch.interval, interval)) ||
                       (attempt.scope.record && Overlaps(attempt.scope.interval, interval));
            };
            VisitRelations(snapshots.infra_relations, [&](InfraRelation relation) {
                const auto& record = *relation.record;
                if (record.kind != infra::RelationKind::RpcInboundAttempt) {
                    downstream.push_back(relation);
                    return;
                }
                if (record.local_attempt_id != 0) {
                    if (const auto it = by_attempt.find(record.local_attempt_id);
                        it != by_attempt.end() && overlaps_any_fw(attempts[it->second], relation.interval)) {
                        PreferRelation(attempts[it->second].inbound, relation);
                        return;
                    }
                }
                if (relation.active) {
                    auto& standalone = attempts.emplace_back();
                    standalone.id = record.local_attempt_id;
                    standalone.inbound = relation;
                }
            });
        }
        for (auto& attempt : attempts) {
            if (!attempt.inbound.record)
                continue;
            const auto interval = attempt.inbound.interval;
            if (attempt.handoff.record && !Overlaps(attempt.handoff.interval, interval))
                attempt.handoff = {};
            if (attempt.dispatch.record && !Overlaps(attempt.dispatch.interval, interval))
                attempt.dispatch = {};
            if (attempt.scope.record && !Overlaps(attempt.scope.interval, interval))
                attempt.scope = {};
        }
        attempts.erase(std::remove_if(attempts.begin(), attempts.end(),
                                      [](const auto& attempt) { return !attempt.IsActive(); }),
                       attempts.end());
    }

    Id WaitSnapshotNs() const { return waits ? waits->snapshot_ns : 0; }

    const co::WaitSnapshot* waits;
    const co::WaitAnalysisReport* analysis;
    const fw::RelationSnapshot* fw_relations;
    std::vector<AttemptEvidence> attempts;
    std::vector<InfraRelation> downstream;
    std::vector<FwRelation> borrows;
};

bool IsDownstream(infra::RelationKind kind) {
    return kind == infra::RelationKind::HttpPoolBorrow || kind == infra::RelationKind::RedisPoolBorrow ||
           kind == infra::RelationKind::MongoOpExecution || kind == infra::RelationKind::RpcOutboundCall ||
           kind == infra::RelationKind::NetIoWait;
}

/**
 * 热点和环没有独立时间戳。没有活动等待快照的时刻时，只关联尚未结束的执行。
 */
bool AnalysisOverlaps(FwRelation execution, Id snapshot_ns) {
    return snapshot_ns == 0 ? execution.active : Overlaps(execution.interval, {snapshot_ns, snapshot_ns});
}

void AddWaitEvidence(CorrelatedAttempt& item, FwRelation execution, const Evidence& evidence,
                     const CorrelateQuery& query, std::size_t limit, CorrelatedReport& report) {
    const auto handler = item.handler_coroutine_id;
    const auto now = evidence.WaitSnapshotNs();
    std::set<LockKey> related;
    if (evidence.waits) {
        for (const auto& wait : evidence.waits->active_waits) {
            if (wait.coroutine_id == handler && MatchLock(query, wait) && Overlaps(execution.interval, WaitInterval(wait, now))) {
                Append(item.active_waits, wait, limit, report);
                related.emplace(wait.resource_id, wait.resource_gen);
            }
        }
    }
    if (!evidence.analysis)
        return;
    const bool analysis_overlaps = AnalysisOverlaps(execution, now);
    if (analysis_overlaps) {
        for (const auto& cycle : evidence.analysis->suspected_cycles) {
            const bool matches = std::any_of(cycle.edges.begin(), cycle.edges.end(), [&](const auto& edge) {
                return MatchLock(query, edge) && (edge.waiter_coroutine_id == handler || edge.holder_coroutine_id == handler);
            });
            if (!matches)
                continue;
            for (const auto& edge : cycle.edges)
                related.emplace(edge.resource_id, edge.resource_gen);
            if (item.suspected_cycles.size() == limit) {
                report.partial = true;
                continue;
            }
            auto& copy = item.suspected_cycles.emplace_back();
            copy.cross_time_snapshot = cycle.cross_time_snapshot;
            copy.any_has_timeout_or_cancel = cycle.any_has_timeout_or_cancel;
            copy.incomplete_coverage = cycle.incomplete_coverage || cycle.edges.size() > limit;
            report.partial |= cycle.edges.size() > limit;
            copy.edges.assign(cycle.edges.begin(), cycle.edges.begin() + std::min(limit, cycle.edges.size()));
        }
    }
    std::set<LockKey> seen;
    const auto add_locks = [&](const auto& locks) {
        for (const auto& lock : locks) {
            const LockKey key{lock.resource_id, lock.resource_gen};
            if (MatchLock(query, lock) &&
                ((analysis_overlaps && lock.current_holder_coroutine_id == handler) ||
                 (lock.resource_id != 0 && related.count(key) != 0)) &&
                seen.insert(key).second) {
                Append(item.related_locks, lock, limit, report);
            }
        }
    };
    add_locks(evidence.analysis->top_by_contended_count);
    add_locks(evidence.analysis->top_by_total_wait_ns);
}

void AddAttempts(CorrelatedReport& report, const Evidence& evidence, const CorrelateQuery& query, std::size_t limit) {
    for (const auto& attempt : evidence.attempts) {
        if (!MatchId(query.local_attempt_id, attempt.id))
            continue;
        const auto execution = attempt.Execution();
        const auto handler = execution.record ? execution.record->exec_coroutine_id : 0;
        const auto dispatch_id = attempt.dispatch.record ? attempt.dispatch.record->dispatch_coroutine_id : 0;
        const auto* metadata = attempt.scope.record ? attempt.scope.record : attempt.dispatch.record;
        if (!metadata)
            metadata = attempt.handoff.record;
        const auto inbound_id = !metadata && attempt.inbound.record ? attempt.inbound.record->coroutine_id : 0;
        if ((!MatchId(query.coroutine_id, handler) && !MatchId(query.coroutine_id, dispatch_id) && !MatchId(query.coroutine_id, inbound_id)) ||
            !MatchService(query, metadata ? metadata->entity_id : "", metadata ? metadata->entity_generation : 0,
                          metadata ? metadata->actor_key : ""))
            continue;
        if (!Append(report.attempts, CorrelatedAttempt{}, limit, report))
            break;
        auto& item = report.attempts.back();
        item.local_attempt_id = attempt.id;
        item.handler_coroutine_id = handler;
        item.dispatch_coroutine_id = dispatch_id;
        item.business_scope_exited = execution.record && !execution.active;
        if (metadata) {
            item.service_name = metadata->entity_id;
            item.service_generation = metadata->entity_generation;
            item.actor_key = metadata->actor_key;
            item.request_id = metadata->request_id;
        }
        if (attempt.inbound.record)
            item.infra_attempt = *attempt.inbound.record;
        if (attempt.handoff.record)
            item.handoff = *attempt.handoff.record;
        if (attempt.dispatch.record)
            item.dispatch = *attempt.dispatch.record;
        if (attempt.scope.record) {
            item.scope_binding = *attempt.scope.record;
            item.scope_token = attempt.scope.record->binding_or_scope_token;
            item.parent_scope_token = attempt.scope.record->parent_token;
        }
        if (handler == 0)
            continue;
        AddWaitEvidence(item, execution, evidence, query, limit, report);
        for (auto relation : evidence.downstream) {
            if (relation.record->coroutine_id == handler && IsDownstream(relation.record->kind) &&
                Overlaps(execution.interval, relation.interval) && !Append(item.downstream_infra, *relation.record, limit, report))
                break;
        }
        for (auto borrow : evidence.borrows) {
            if (borrow.record->exec_coroutine_id == handler && Overlaps(execution.interval, borrow.interval) &&
                !Append(item.component_borrows, *borrow.record, limit, report))
                break;
        }
    }
}

FwRelation FindOwner(const Evidence& evidence, Id coroutine_id, Interval observed, bool dispatch_allowed) {
    FwRelation best;
    if (coroutine_id == 0)
        return best;
    const auto consider = [&](FwRelation candidate) {
        if (!Overlaps(candidate.interval, observed))
            return;
        const auto rank = [](FwRelation relation) {
            return std::make_tuple(relation.record->kind == fw::RelationKind::RequestScopeBinding,
                                   relation.interval.start, relation.active, relation.record->binding_or_scope_token);
        };
        if (!best.record || rank(candidate) > rank(best))
            best = candidate;
    };
    for (const auto& attempt : evidence.attempts) {
        const auto execution = attempt.Execution();
        if (execution.record && execution.record->exec_coroutine_id == coroutine_id)
            consider(execution);
        const auto* dispatch = attempt.dispatch.record;
        if (dispatch_allowed && dispatch && dispatch->dispatch_coroutine_id == coroutine_id && !dispatch->dispatch_exited &&
            (!execution.record || execution.record->exec_coroutine_id != coroutine_id))
            consider(attempt.dispatch);
    }
    return best;
}

template <class Attribution>
void Attribute(Attribution& result, const fw::RelationRecord& owner) {
    result.attributed = true;
    result.service_name = owner.entity_id;
    result.service_generation = owner.entity_generation;
    result.actor_key = owner.actor_key;
    result.local_attempt_id = owner.local_attempt_id;
    if (owner.kind == fw::RelationKind::RequestScopeBinding)
        result.scope_token = owner.binding_or_scope_token;
}

void AddReverse(CorrelatedReport& report, const Evidence& evidence, const CorrelateQuery& query, std::size_t limit) {
    struct Candidate {
        Id id;
        Interval observed;
        bool own_wait{false};
        std::set<std::tuple<Id, Id, Id, Id>> waits_seen;
    };
    std::vector<Candidate> candidates;
    std::map<Id, std::size_t> by_id;
    const auto observation_ns = evidence.WaitSnapshotNs() != 0 ? evidence.WaitSnapshotNs() : evidence.fw_relations ? evidence.fw_relations->snapshot_ns
                                                                                                                   : 0;
    const Interval point{observation_ns, observation_ns};
    const auto add_id = [&](Id id, Interval observed, bool own_wait = false) -> std::optional<std::size_t> {
        if (id == 0 || !MatchId(query.coroutine_id, id))
            return std::nullopt;
        const auto it = by_id.find(id);
        if (it != by_id.end()) {
            const std::size_t idx = it->second;
            if ((own_wait && !candidates[idx].own_wait) ||
                (own_wait == candidates[idx].own_wait && observed.start > candidates[idx].observed.start)) {
                candidates[idx].observed = observed;
                candidates[idx].own_wait = own_wait;
            }
            return idx;
        }
        ReverseCoroutineAttribution item;
        item.coroutine_id = id;
        if (!Append(report.reverse_attributions, std::move(item), limit, report))
            return std::nullopt;
        const std::size_t idx = candidates.size();
        by_id.emplace(id, idx);
        candidates.push_back({id, observed, own_wait, {}});
        return idx;
    };
    if (query.coroutine_id != 0)
        add_id(query.coroutine_id, point);
    const auto add_waits = [&](const auto& waits) {
        for (const auto& wait : waits) {
            if (!MatchLock(query, wait))
                continue;
            const auto interval = WaitInterval(wait, evidence.WaitSnapshotNs());
            if (const auto idx = add_id(wait.coroutine_id, interval, true)) {
                if (candidates[*idx].waits_seen.emplace(wait.generation, wait.wait_gen, wait.resource_id, wait.start_ns).second)
                    Append(report.reverse_attributions[*idx].active_waits, wait, limit, report);
            }
            if (wait.holder_kind == co::HolderKind::UniqueCoroutine)
                add_id(wait.holder_coroutine_id, interval);
        }
    };
    if (evidence.waits)
        add_waits(evidence.waits->active_waits);
    if (evidence.analysis) {
        add_waits(evidence.analysis->active_waits);
        for (const auto& cycle : evidence.analysis->suspected_cycles) {
            for (const auto& edge : cycle.edges) {
                if (MatchLock(query, edge)) {
                    add_id(edge.waiter_coroutine_id, point);
                    add_id(edge.holder_coroutine_id, point);
                }
            }
        }
        const auto add_holders = [&](const auto& locks) {
            for (const auto& lock : locks) {
                if (MatchLock(query, lock))
                    add_id(lock.current_holder_coroutine_id, point);
            }
        };
        add_holders(evidence.analysis->top_by_contended_count);
        add_holders(evidence.analysis->top_by_total_wait_ns);
    }
    for (std::size_t i = 0; i < candidates.size(); ++i) {
        auto& item = report.reverse_attributions[i];
        const auto owner = FindOwner(evidence, candidates[i].id, candidates[i].observed, true);
        if (owner.record) {
            Attribute(item, *owner.record);
            if (owner.record->kind == fw::RelationKind::RequestScopeBinding)
                item.parent_scope_token = owner.record->parent_token;
        }
    }
}

void AddSharedResources(CorrelatedReport& report, const Evidence& evidence, const CorrelateQuery& query, std::size_t limit) {
    std::map<SharedKey, std::size_t> by_resource;
    for (auto relation : evidence.downstream) {
        const auto& record = *relation.record;
        if (!relation.active || !record.shared_resource || !MatchId(query.shared_resource_id, record.resource_id))
            continue;
        const SharedKey key{record.kind, record.resource_id, record.resource_gen};
        auto it = by_resource.find(key);
        if (it == by_resource.end()) {
            const auto index = report.shared_resources.size();
            if (!Append(report.shared_resources, SharedResourceView{record.kind, record.resource_id, record.resource_gen, 0, 0, {}}, limit, report))
                continue;
            it = by_resource.emplace(key, index).first;
        }
        auto& pool = report.shared_resources[it->second];
        pool.active_borrowers += record.phase == infra::RelationPhase::Active || record.phase == infra::RelationPhase::LeaseHeld;
        pool.queued_waiters += record.phase == infra::RelationPhase::Queued;
        SharedResourceUser user{};
        user.infra_relation = record;
        if (const auto owner = FindOwner(evidence, record.coroutine_id, relation.interval, false); owner.record)
            Attribute(user, *owner.record);
        Append(pool.users, std::move(user), limit, report);
    }
}

void CorrelateInto(CorrelatedReport& report, const LayerSnapshots& snapshots, const CorrelateQuery& query) {
    report.layers.reserve(3);
    report.missing_layers.reserve(3);
    AddLayer(report, Layer::Coroutine, snapshots.coroutine_status, snapshots.coroutine_waits, snapshots.coroutine_analysis);
    AddLayer(report, Layer::Infra, snapshots.infra_status, snapshots.infra_relations);
    AddLayer(report, Layer::Framework, snapshots.framework_status, snapshots.framework_relations);
    const auto limit = std::min(query.max_items, kMaxItems);
    const Evidence evidence(snapshots);
    AddAttempts(report, evidence, query, limit);
    AddReverse(report, evidence, query, limit);
    AddSharedResources(report, evidence, query, limit);
    if (evidence.fw_relations) {
        for (const auto& hotspot : evidence.fw_relations->mailbox_hotspots) {
            if (MatchService(query, hotspot.service_name, hotspot.service_generation, hotspot.actor_key) &&
                !Append(report.mailbox_hotspots, hotspot, limit, report))
                break;
        }
    }
}

class CaptureBudget {
public:
    explicit CaptureBudget(const CorrelateQuery& query)
        : deadline_(Clock::now() + std::clamp(query.timeout, std::chrono::milliseconds::zero(), kMaxTimeout)),
          limit_(std::min(query.max_items, kMaxItems)) {}

    template <class Snapshot, class Control, class Options, class Read>
    Snapshot ReadLayer(const Control& control, Options options, Read read) const {
        Snapshot snapshot;
        if (!control.compiled)
            return snapshot;
        snapshot.status = decltype(snapshot.status)::Ok;
        if (!control.enabled)
            return snapshot;
        options.max_items = limit_;
        options.timeout = std::chrono::duration_cast<std::chrono::milliseconds>(deadline_ - Clock::now());
        if (options.timeout > std::chrono::milliseconds::zero())
            snapshot = read(options);
        else
            snapshot.partial = snapshot.timed_out = true;
        if (Clock::now() >= deadline_)
            snapshot.partial = snapshot.timed_out = true;
        return snapshot;
    }

private:
    Clock::time_point deadline_;
    std::size_t limit_;
};

template <class T>
void MoveAppend(std::vector<T>& to, std::vector<T>& from) {
    to.insert(to.end(), std::make_move_iterator(from.begin()), std::make_move_iterator(from.end()));
}

/**
 * 补读只合并同一采集代；区间使用较早的观测时刻，不把早先的活动记录延长到补读时刻。
 */
template <class Snapshot>
bool Merge(Snapshot& primary, Snapshot& extra) {
    using Status = decltype(primary.status);
    primary.partial |= extra.partial;
    primary.timed_out |= extra.timed_out;
    primary.dropped_total = std::max(primary.dropped_total, extra.dropped_total);
    if (extra.status != Status::Ok || (primary.generation != 0 && extra.generation != primary.generation)) {
        primary.partial = true;
        return false;
    }
    if (extra.generation == 0 && extra.snapshot_ns == 0)
        return false;
    if (primary.status != Status::Ok)
        primary.partial = true;
    primary.status = Status::Ok;
    primary.generation = extra.generation;
    primary.snapshot_ns = primary.snapshot_ns == 0 ? extra.snapshot_ns : std::min(primary.snapshot_ns, extra.snapshot_ns);
    MoveAppend(primary.active_relations, extra.active_relations);
    MoveAppend(primary.recent_events, extra.recent_events);
    return true;
}

template <class Snapshot, class Predicate>
void RemoveRelations(Snapshot& snapshot, Predicate predicate) {
    const auto remove = [&](auto& records) {
        records.erase(std::remove_if(records.begin(), records.end(), predicate), records.end());
    };
    remove(snapshot.active_relations);
    remove(snapshot.recent_events);
}

fw::RelationSnapshot CaptureFramework(const CaptureBudget& budget, const fw::ControlStatus& control, const CorrelateQuery& query) {
    const auto read = [&](fw::QueryOptions options) {
        return budget.ReadLayer<fw::RelationSnapshot>(control, std::move(options), fw::QueryRelations);
    };
    fw::QueryOptions options;
    options.local_attempt_id_filter = query.local_attempt_id;
    options.coroutine_id_filter = query.local_attempt_id == 0 ? query.coroutine_id : 0;
    auto snapshot = read(options);
    if (!control.enabled)
        return snapshot;

    /**
     * 借用不携带本地尝试标识；排队交接没有执行协程。单独补读，不把过滤器错误地施加在关联边上。
     */
    if (query.local_attempt_id != 0) {
        fw::QueryOptions borrow;
        borrow.kind_filter = fw::RelationKind::ComponentBorrow;
        borrow.coroutine_id_filter = query.coroutine_id;
        auto extra = read(borrow);
        RemoveRelations(extra, [](const auto& record) { return record.local_attempt_id != 0; });
        Merge(snapshot, extra);
    } else if (query.coroutine_id != 0) {
        fw::QueryOptions handoff;
        handoff.kind_filter = fw::RelationKind::InboundHandoff;
        auto extra = read(handoff);
        RemoveRelations(extra, [&](const auto& record) {
            return record.exec_coroutine_id == query.coroutine_id || record.dispatch_coroutine_id == query.coroutine_id;
        });
        Merge(snapshot, extra);

        fw::QueryOptions mailbox;
        mailbox.kind_filter = fw::RelationKind::MailboxTask;
        mailbox.entity_name_filter = query.service_name;
        mailbox.entity_generation_filter = query.service_generation;
        auto hotspots = read(std::move(mailbox));
        hotspots.active_relations.clear();
        hotspots.recent_events.clear();
        if (Merge(snapshot, hotspots))
            snapshot.mailbox_hotspots = std::move(hotspots.mailbox_hotspots);
    }
    return snapshot;
}

infra::RelationSnapshot CaptureInfra(const CaptureBudget& budget, const infra::ControlStatus& control, const CorrelateQuery& query) {
    const auto read = [&](infra::QueryOptions options) {
        return budget.ReadLayer<infra::RelationSnapshot>(control, options, infra::QueryRelations);
    };
    infra::QueryOptions options;
    options.coroutine_id_filter = query.coroutine_id;
    auto snapshot = read(options);
    if (!control.enabled)
        return snapshot;
    if (query.local_attempt_id != 0 || query.coroutine_id != 0) {
        infra::QueryOptions inbound;
        inbound.kind_filter = infra::RelationKind::RpcInboundAttempt;
        inbound.local_attempt_id_filter = query.local_attempt_id;
        auto extra = read(inbound);
        if (query.coroutine_id == 0) {
            if (!extra.active_relations.empty() || !extra.recent_events.empty()) {
                RemoveRelations(snapshot, [&](const auto& record) {
                    return record.kind == infra::RelationKind::RpcInboundAttempt && record.local_attempt_id == query.local_attempt_id;
                });
            }
        } else {
            RemoveRelations(extra, [&](const auto& record) { return record.coroutine_id == query.coroutine_id; });
        }
        Merge(snapshot, extra);
    }
    if (query.coroutine_id != 0 && query.shared_resource_id != 0) {
        infra::QueryOptions resource;
        resource.resource_id_filter = query.shared_resource_id;
        auto extra = read(resource);
        RemoveRelations(extra, [&](const auto& record) { return !record.shared_resource || record.coroutine_id == query.coroutine_id; });
        Merge(snapshot, extra);
    }
    return snapshot;
}

}

CorrelatedReport CorrelateSnapshots(const LayerSnapshots& snapshots, const CorrelateQuery& query) {
    CorrelatedReport report;
    CorrelateInto(report, snapshots, query);
    return report;
}

CorrelatedReport QueryCorrelated(const CorrelateQuery& query) noexcept {
    CorrelatedReport report;
    try {
        const CaptureBudget budget(query);
        LayerSnapshots snapshots;
        snapshots.coroutine_status = co::Status();
        snapshots.infra_status = infra::Status();
        snapshots.framework_status = fw::Status();
        snapshots.coroutine_analysis = budget.ReadLayer<co::WaitAnalysisReport>(snapshots.coroutine_status, co::QueryOptions{}, co::AnalyzeWaitCyclesAndHotspots);
        snapshots.coroutine_waits = budget.ReadLayer<co::WaitSnapshot>(snapshots.coroutine_status, co::QueryOptions{}, co::QueryWaitSnapshot);
        snapshots.framework_relations = CaptureFramework(budget, snapshots.framework_status, query);
        snapshots.infra_relations = CaptureInfra(budget, snapshots.infra_status, query);
        CorrelateInto(report, snapshots, query);
    } catch (const std::bad_alloc&) {
        report.partial = true;
    }
    return report;
}

}
