/**
 * @file Diagnostics.cc
 * @brief 保存单个采集窗口内的框架关系、近期终态和邮箱排队样本。
 */
#include <bbt/framework/internal/DiagHooks.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

#include <algorithm>
#include <array>
#include <ctime>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>

namespace bbt::framework::diagnostics {

namespace detail {
std::atomic<std::uint64_t> g_fw_diag_active_generation{0};
}

namespace {

using detail::g_fw_diag_active_generation;
using Clock = std::chrono::steady_clock;

constexpr std::size_t kMemoryBudget = 2 * 1024 * 1024;
constexpr std::size_t kRelationShards = 32;
constexpr std::size_t kActiveSlots = 64;
constexpr std::size_t kRecentSlots = 128;
constexpr std::size_t kMailboxShards = 16;
constexpr std::size_t kMailboxSlots = 32;
constexpr std::size_t kMaxQueryItems = 100;
constexpr std::uint64_t kNsPerSecond = 1000000000;
constexpr std::chrono::milliseconds kMaxDuration{30000};
constexpr std::chrono::milliseconds kMaxQueryTimeout{100};

struct ShardState {
    std::mutex mutex;
    std::uint64_t generation{0};
    std::uint64_t admitted_in_window{0};
    std::uint64_t window_quota{0};

    void Reset(std::uint64_t new_gen, std::uint64_t quota) noexcept {
        generation = new_gen;
        admitted_in_window = 0;
        window_quota = quota;
    }
};

struct RelationShard : ShardState {
    std::array<RelationRecord, kActiveSlots> active;
    std::array<RelationRecord, kRecentSlots> recent;
    std::uint64_t next_record_gen{0};
    std::size_t recent_count{0};
    std::size_t recent_next{0};
};

struct MailboxSample {
    std::uint64_t generation{0};
    std::size_t key_hash{0};
    std::uint64_t service_generation{0};
    char service_name[48]{};
    char actor_key[48]{};
    std::uint32_t current_queued{0};
    std::uint32_t peak_queued{0};
    std::uint64_t active_drain_coroutine_id{0};
    std::uint64_t max_queue_wait_ns{0};
    std::uint64_t total_queue_wait_ns{0};
    std::uint64_t enqueued_samples{0};
};

struct MailboxShard : ShardState {
    std::array<MailboxSample, kMailboxSlots> slots;
};

struct FrameworkDiagWorkspace {
    std::array<RelationShard, kRelationShards> relations;
    std::array<MailboxShard, kMailboxShards> mailboxes;
    std::uint64_t window_start_ns{0};
    std::atomic<std::uint64_t> window_deadline_ns{0};
    std::atomic<std::uint64_t> dropped_total{0};

    /* 由控制锁保护；历史丢弃不影响新窗口的 partial。 */
    std::uint64_t drops_at_window_start{0};
    bool expired{false};
};

static_assert(sizeof(FrameworkDiagWorkspace) <= kMemoryBudget);

std::mutex g_control_mtx;

/* 只在首次 Enable 时写入；经代次发布后，工作区不再搬移或释放。 */
std::unique_ptr<FrameworkDiagWorkspace> g_workspace;
std::uint64_t g_next_gen{0};
std::atomic<unsigned> g_active_readers{0};

std::uint64_t MonotonicNs(clockid_t clock) noexcept {
    timespec now{};
    if (::clock_gettime(clock, &now) == 0) {
        return static_cast<std::uint64_t>(now.tv_sec) * kNsPerSecond + now.tv_nsec;
    }
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

std::uint64_t NowNs() noexcept {
    return MonotonicNs(CLOCK_MONOTONIC);
}

void ExpireWindowLocked(std::uint64_t gen) noexcept {
    if (g_fw_diag_active_generation.compare_exchange_strong(gen, 0, std::memory_order_acq_rel)) {
        g_workspace->expired = true;
    }
}

std::uint64_t ActiveGenerationLocked(std::uint64_t now) noexcept {
    const auto gen = detail::ActiveGeneration();
    if (gen != 0 && now >= g_workspace->window_deadline_ns.load(std::memory_order_relaxed)) {
        ExpireWindowLocked(gen);
        return 0;
    }
    return gen;
}

/**
 * 关闭和过期的仲裁只在控制锁内发生；写者先放开分片锁，避免和 Enable 的扫描形成锁环。
 */
void ExpireWindow(std::uint64_t gen) noexcept {
    std::lock_guard lock(g_control_mtx);
    ExpireWindowLocked(gen);
}

template <typename Shard, typename FindSlot, typename Sample>
void WriteSample(std::uint64_t expected_gen, Shard& shard, FindSlot find_slot, Sample sample) noexcept {
    std::unique_lock lock(shard.mutex);
    if (expected_gen == 0 || shard.generation != expected_gen || detail::ActiveGeneration() != expected_gen) {
        return;
    }

    /**
     * 先按窗口分片定额与空闲槽位做无时钟门控，均通过后再读单调时钟检查窗口期限。
     */
    if (shard.admitted_in_window >= shard.window_quota) {
        g_workspace->dropped_total.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    auto* slot = find_slot();
    if (!slot) {
        g_workspace->dropped_total.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    const auto now = NowNs();
    const auto deadline = g_workspace->window_deadline_ns.load(std::memory_order_relaxed);
    if (now >= deadline) {
        lock.unlock();
        ExpireWindow(expected_gen);
        return;
    }
    ++shard.admitted_in_window;
    sample(*slot, now);
}

std::uint64_t QueueWaitNs(std::uint64_t enqueued_ns, std::uint64_t now) noexcept {
    return enqueued_ns != 0 && now >= enqueued_ns ? now - enqueued_ns : 0;
}

std::string_view ShortId(std::string_view id) noexcept {
    return id.substr(0, sizeof(RelationRecord::entity_id) - 1);
}

void CopyId(char (&dst)[48], std::string_view id) noexcept {
    id = ShortId(id);
    if (!id.empty()) {
        std::memcpy(dst, id.data(), id.size());
    }
    dst[id.size()] = '\0';
}

std::size_t MixKey(std::size_t seed, std::size_t value) noexcept {
    return seed ^ (value + 0x9e3779b9u + (seed << 6) + (seed >> 2));
}

RelationRecord* FindRecord(RelationShard& shard, const detail::RelationToken& token) noexcept {
    auto& record = shard.active[token.slot];
    return record.generation == token.generation && record.record_gen == token.record_gen ? &record : nullptr;
}

/**
 * 已准入的关系不再消耗采样配额；在分片锁内核对窗口和槽位后维护其状态。
 */
template <typename Update>
void UpdateAdmittedRelation(const detail::RelationToken& token, Update update) noexcept {
    const auto gen = detail::ActiveGeneration();
    if (!token.valid() || gen == 0 || token.generation != gen ||
        token.shard >= kRelationShards || token.slot >= kActiveSlots) {
        return;
    }
    auto& shard = g_workspace->relations[token.shard];
    std::unique_lock lock(shard.mutex);
    if (shard.generation != gen || detail::ActiveGeneration() != gen) {
        return;
    }
    auto* record = FindRecord(shard, token);
    if (!record) {
        return;
    }
    const auto now = NowNs();
    if (now >= g_workspace->window_deadline_ns.load(std::memory_order_relaxed)) {
        lock.unlock();
        ExpireWindow(gen);
        return;
    }
    update(shard, *record, now);
}

bool MatchesEndpoint(std::string_view name, std::uint64_t gen, const QueryOptions& opts) noexcept {
    return (opts.entity_name_filter.empty() || name == opts.entity_name_filter) &&
           (opts.entity_generation_filter == 0 || gen == opts.entity_generation_filter);
}

bool Matches(const RelationRecord& record, const QueryOptions& opts) noexcept {
    if (opts.local_attempt_id_filter != 0 && record.local_attempt_id != opts.local_attempt_id_filter)
        return false;
    return (!opts.kind_filter || record.kind == *opts.kind_filter) &&
           (opts.coroutine_id_filter == 0 || opts.coroutine_id_filter == record.dispatch_coroutine_id ||
            opts.coroutine_id_filter == record.exec_coroutine_id) &&
           (MatchesEndpoint(record.entity_id, record.entity_generation, opts) ||
            MatchesEndpoint(record.target_id, record.target_generation, opts));
}

bool Matches(const MailboxSample& sample, const QueryOptions& opts) noexcept {
    return (opts.coroutine_id_filter == 0 || opts.coroutine_id_filter == sample.active_drain_coroutine_id) &&
           MatchesEndpoint(sample.service_name, sample.service_generation, opts);
}

struct ReaderSlot {
    ~ReaderSlot() { g_active_readers.fetch_sub(1, std::memory_order_relaxed); }
};

/**
 * 查询不等待分片锁；竞争或换代时只跳过相应分片，返回前再核对整个快照的代次。
 */
template <typename Shards, typename Visit>
void ScanShards(Shards& shards, RelationSnapshot& snapshot, Clock::time_point deadline, Visit visit) {
    for (auto& shard : shards) {
        if (Clock::now() >= deadline) {
            snapshot.partial = true;
            snapshot.timed_out = true;
            return;
        }
        std::unique_lock lock(shard.mutex, std::try_to_lock);
        if (!lock || shard.generation != snapshot.generation) {
            snapshot.partial = true;
            continue;
        }
        if (!visit(shard)) {
            return;
        }
    }
}

/**
 * 预留容量后在分片锁内只复制定长记录。堆顶是当前保留项中优先级最低的一项。
 */
template <typename Record, typename HigherPriority>
void KeepTop(std::vector<Record>& items, const Record& record, std::size_t limit,
             HigherPriority higher_priority, bool& partial) {
    if (items.size() < limit) {
        items.push_back(record);
        std::push_heap(items.begin(), items.end(), higher_priority);
        return;
    }
    partial = true;
    if (limit != 0 && higher_priority(record, items.front())) {
        std::pop_heap(items.begin(), items.end(), higher_priority);
        items.back() = record;
        std::push_heap(items.begin(), items.end(), higher_priority);
    }
}

void CollectActive(FrameworkDiagWorkspace& workspace, RelationSnapshot& snapshot, const QueryOptions& opts,
                   std::size_t limit, Clock::time_point deadline) {
    snapshot.active_relations.reserve(limit);
    ScanShards(workspace.relations, snapshot, deadline, [&](const RelationShard& shard) {
        for (const auto& record : shard.active) {
            if (record.generation == snapshot.generation && Matches(record, opts)) {
                if (snapshot.active_relations.size() == limit) {
                    snapshot.partial = true;
                    return false;
                }
                snapshot.active_relations.push_back(record);
            }
        }
        return true;
    });
}

void CollectHotspots(FrameworkDiagWorkspace& workspace, RelationSnapshot& snapshot, const QueryOptions& opts,
                     std::size_t limit, Clock::time_point deadline) {
    if (opts.kind_filter && *opts.kind_filter != RelationKind::MailboxTask) {
        return;
    }
    const auto hotter = [](const MailboxSample& left, const MailboxSample& right) {
        return left.peak_queued != right.peak_queued ? left.peak_queued > right.peak_queued
                                                     : left.max_queue_wait_ns > right.max_queue_wait_ns;
    };
    std::vector<MailboxSample> top;
    top.reserve(limit);
    ScanShards(workspace.mailboxes, snapshot, deadline, [&](const MailboxShard& shard) {
        for (const auto& sample : shard.slots) {
            if (sample.generation == snapshot.generation && Matches(sample, opts)) {
                KeepTop(top, sample, limit, hotter, snapshot.partial);
            }
        }
        return true;
    });
    std::sort_heap(top.begin(), top.end(), hotter);
    snapshot.mailbox_hotspots.reserve(top.size());
    for (const auto& sample : top) {
        snapshot.mailbox_hotspots.push_back({sample.service_name, sample.service_generation, sample.actor_key,
                                             sample.current_queued, sample.peak_queued,
                                             sample.active_drain_coroutine_id, sample.max_queue_wait_ns,
                                             sample.total_queue_wait_ns, sample.enqueued_samples});
    }
}

void CollectRecent(FrameworkDiagWorkspace& workspace, RelationSnapshot& snapshot, const QueryOptions& opts,
                   std::size_t limit, Clock::time_point deadline) {
    const auto newer = [](const RelationRecord& left, const RelationRecord& right) {
        return left.updated_ns > right.updated_ns;
    };
    snapshot.recent_events.reserve(limit);
    ScanShards(workspace.relations, snapshot, deadline, [&](const RelationShard& shard) {
        for (std::size_t i = 0; i < shard.recent_count; ++i) {
            const auto& record = shard.recent[i];
            if (Matches(record, opts)) {
                KeepTop(snapshot.recent_events, record, limit, newer, snapshot.partial);
            }
        }
        return true;
    });
    std::sort_heap(snapshot.recent_events.begin(), snapshot.recent_events.end(), newer);
}

}

SwitchStatus Enable(const EnableOptions& options) noexcept {
    if (options.duration <= std::chrono::milliseconds::zero()) {
        return SwitchStatus::InvalidArgument;
    }
    std::unique_lock control(g_control_mtx, std::try_to_lock);
    if (!control) {
        return SwitchStatus::Busy;
    }
    if (ActiveGenerationLocked(NowNs()) != 0) {
        return SwitchStatus::Busy;
    }
    if (!g_workspace) {
        g_workspace.reset(new (std::nothrow) FrameworkDiagWorkspace{});
        if (!g_workspace) {
            return SwitchStatus::Busy;
        }
    }

    g_fw_diag_active_generation.store(0, std::memory_order_release);
    const auto gen = ++g_next_gen;
    auto& workspace = *g_workspace;
    const auto duration = std::min(options.duration, kMaxDuration);
    const auto duration_secs =
        std::max<std::uint64_t>(1, static_cast<std::uint64_t>((duration.count() + 999) / 1000));
    const auto window_quota = static_cast<std::uint64_t>(options.max_samples_per_sec_per_shard) * duration_secs;
    for (auto& shard : workspace.relations) {
        std::lock_guard lock(shard.mutex);
        shard.Reset(gen, window_quota);
        shard.active.fill(RelationRecord{});
        shard.next_record_gen = 0;
        shard.recent_count = 0;
        shard.recent_next = 0;
    }
    for (auto& shard : workspace.mailboxes) {
        std::lock_guard lock(shard.mutex);
        shard.Reset(gen, window_quota);
    }

    workspace.window_start_ns = NowNs();
    workspace.window_deadline_ns.store(
        workspace.window_start_ns + std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count(),
        std::memory_order_relaxed);
    workspace.expired = false;
    workspace.drops_at_window_start = workspace.dropped_total.load(std::memory_order_relaxed);
    g_fw_diag_active_generation.store(gen, std::memory_order_release);
    return SwitchStatus::Ok;
}

SwitchStatus Disable() noexcept {
    std::unique_lock control(g_control_mtx, std::try_to_lock);
    if (!control) {
        return SwitchStatus::Busy;
    }
    g_fw_diag_active_generation.store(0, std::memory_order_release);
    return SwitchStatus::Ok;
}

ControlStatus Status() noexcept {
    std::lock_guard control(g_control_mtx);
    ControlStatus status;
    status.compiled = true;
    status.memory_budget_bytes = kMemoryBudget;
    if (g_workspace) {
        status.enabled = ActiveGenerationLocked(NowNs()) != 0;
        status.expired = g_workspace->expired;
        status.generation = g_next_gen;
        status.window_start_ns = g_workspace->window_start_ns;
        status.window_deadline_ns = g_workspace->window_deadline_ns.load(std::memory_order_relaxed);
        status.memory_used_bytes = sizeof(FrameworkDiagWorkspace);
        status.dropped_total = g_workspace->dropped_total.load(std::memory_order_relaxed);
    }
    return status;
}

RelationSnapshot QueryRelations(const QueryOptions& opts) noexcept {
    RelationSnapshot snapshot;
    if (g_active_readers.fetch_add(1, std::memory_order_relaxed) >= 2) {
        g_active_readers.fetch_sub(1, std::memory_order_relaxed);
        snapshot.status = SwitchStatus::Busy;
        return snapshot;
    }
    const ReaderSlot reader;
    snapshot.status = SwitchStatus::Ok;
    const auto limit = std::min(opts.max_items, kMaxQueryItems);
    const auto deadline = Clock::now() + std::clamp(opts.timeout, std::chrono::milliseconds::zero(), kMaxQueryTimeout);
    FrameworkDiagWorkspace* workspace;
    {
        std::unique_lock control(g_control_mtx, std::try_to_lock);
        if (!control) {
            snapshot.status = SwitchStatus::Busy;
            return snapshot;
        }
        snapshot.snapshot_ns = NowNs();
        snapshot.generation = ActiveGenerationLocked(snapshot.snapshot_ns);
        if (snapshot.generation == 0) {
            return snapshot;
        }
        workspace = g_workspace.get();
        snapshot.window_duration_ns = workspace->window_deadline_ns.load(std::memory_order_relaxed) -
                                      workspace->window_start_ns;
    }

    try {
        CollectActive(*workspace, snapshot, opts, limit, deadline);
        if (!snapshot.timed_out) {
            CollectHotspots(*workspace, snapshot, opts, limit - snapshot.active_relations.size(), deadline);
        }
        if (!snapshot.timed_out) {
            CollectRecent(*workspace, snapshot, opts,
                          limit - snapshot.active_relations.size() - snapshot.mailbox_hotspots.size(), deadline);
        }
    } catch (const std::bad_alloc&) {
        snapshot.partial = true;
    }

    std::unique_lock control(g_control_mtx, std::try_to_lock);
    if (!control || ActiveGenerationLocked(NowNs()) != snapshot.generation) {
        RelationSnapshot empty;
        empty.status = control ? SwitchStatus::Ok : SwitchStatus::Busy;
        empty.snapshot_ns = snapshot.snapshot_ns;
        empty.timed_out = snapshot.timed_out;
        empty.partial = true;
        return empty;
    }
    snapshot.dropped_total = workspace->dropped_total.load(std::memory_order_relaxed);
    snapshot.partial = snapshot.partial || snapshot.dropped_total != workspace->drops_at_window_start;
    return snapshot;
}

namespace detail {

RelationToken RecordRelationBegin(std::uint64_t expected_gen, RelationKind kind, RelationPhase phase,
                                  std::string_view entity_id, std::uint64_t entity_gen,
                                  std::string_view target_id, std::uint64_t target_gen,
                                  std::uint64_t binding_or_scope_token, std::uint64_t parent_token,
                                  std::uint64_t dispatch_co_id, std::uint64_t exec_co_id,
                                  std::string_view request_id, std::string_view actor_key,
                                  std::uint32_t queued_depth, bool shared_resource,
                                  std::uint64_t* start_ns, std::uint64_t local_attempt_id) noexcept {
    if (expected_gen == 0 || ActiveGeneration() != expected_gen) {
        return {};
    }
    const auto entity_hash = std::hash<std::string_view>{}(entity_id);
    const auto shard_index = MixKey(entity_hash, std::hash<std::uint64_t>{}(binding_or_scope_token)) % kRelationShards;
    auto& shard = g_workspace->relations[shard_index];
    RelationToken token;
    WriteSample(
        expected_gen, shard,
        [&]() -> RelationRecord* {
            const auto slot = std::find_if(shard.active.begin(), shard.active.end(), [](const RelationRecord& record) {
                return record.generation == 0;
            });
            return slot == shard.active.end() ? nullptr : &*slot;
        },
        [&](RelationRecord& record, std::uint64_t now) {
            record = {};
            record.generation = expected_gen;
            record.record_gen = ++shard.next_record_gen;
            record.kind = kind;
            record.phase = phase;
            record.local_attempt_id = local_attempt_id;
            record.entity_generation = entity_gen;
            record.target_generation = target_gen;
            record.binding_or_scope_token = binding_or_scope_token;
            record.parent_token = parent_token;
            record.dispatch_coroutine_id = dispatch_co_id;
            record.exec_coroutine_id = exec_co_id;
            record.start_ns = now;
            record.updated_ns = now;
            record.queued_depth = queued_depth;
            record.shared_resource = shared_resource;
            CopyId(record.entity_id, entity_id);
            CopyId(record.target_id, target_id);
            CopyId(record.request_id, request_id);
            CopyId(record.actor_key, actor_key);
            token = {expected_gen, record.record_gen, static_cast<std::uint16_t>(shard_index),
                     static_cast<std::uint16_t>(&record - shard.active.data())};
            if (start_ns) {
                *start_ns = now;
            }
        });
    return token;
}

void RecordRelationUpdate(const RelationToken& token, RelationPhase phase, std::uint64_t exec_co_id,
                          std::uint64_t enqueued_ns, std::uint32_t queued_depth, bool dispatch_exited) noexcept {
    UpdateAdmittedRelation(token, [&](RelationShard&, RelationRecord& record, std::uint64_t now) {
        record.phase = phase;
        record.exec_coroutine_id = exec_co_id;
        if (enqueued_ns != 0)
            record.queue_wait_ns = QueueWaitNs(enqueued_ns, now);
        record.queued_depth = queued_depth;
        record.dispatch_exited = dispatch_exited;
        record.updated_ns = now;
    });
}

void RecordRelationEnd(const RelationToken& token, RelationPhase final_phase) noexcept {
    UpdateAdmittedRelation(token, [&](RelationShard& shard, RelationRecord& record, std::uint64_t now) {
        record.phase = final_phase;
        record.updated_ns = now;
        shard.recent[shard.recent_next] = record;
        shard.recent_next = (shard.recent_next + 1) % kRecentSlots;
        if (shard.recent_count < kRecentSlots) {
            ++shard.recent_count;
        } else {
            g_workspace->dropped_total.fetch_add(1, std::memory_order_relaxed);
        }
        record.generation = 0;
    });
}

std::size_t MailboxHotspotKeyHash(std::string_view service_name, std::uint64_t service_gen,
                                  std::string_view actor_key) noexcept {
    const auto hash = std::hash<std::string_view>{};
    return MixKey(MixKey(hash(service_name), std::hash<std::uint64_t>{}(service_gen)), hash(actor_key));
}

std::uint64_t RecordMailboxHotspotSample(std::uint64_t expected_gen, std::size_t key_hash,
                                         std::string_view service_name, std::uint64_t service_gen,
                                         std::string_view actor_key, std::uint32_t queued_depth,
                                         std::uint64_t drain_co_id, std::uint64_t enqueued_ns,
                                         bool count_enqueue) noexcept {
    if (expected_gen == 0 || ActiveGeneration() != expected_gen) {
        return 0;
    }
    auto& shard = g_workspace->mailboxes[key_hash % kMailboxShards];
    std::uint64_t sampled_ns = 0;
    WriteSample(
        expected_gen, shard,
        [&]() -> MailboxSample* {
            MailboxSample* slot = nullptr;
            for (auto& sample : shard.slots) {
                if (sample.generation != expected_gen) {
                    if (!slot) {
                        slot = &sample;
                    }
                    continue;
                }
                if (sample.key_hash == key_hash && sample.service_generation == service_gen &&
                    ShortId(service_name) == sample.service_name && ShortId(actor_key) == sample.actor_key) {
                    return &sample;
                }
            }
            return slot;
        },
        [&](MailboxSample& slot, std::uint64_t now) {
            if (slot.generation != expected_gen) {
                slot = {};
                slot.generation = expected_gen;
                slot.key_hash = key_hash;
                slot.service_generation = service_gen;
                CopyId(slot.service_name, service_name);
                CopyId(slot.actor_key, actor_key);
            }
            slot.current_queued = queued_depth;
            slot.peak_queued = std::max(slot.peak_queued, queued_depth);
            slot.active_drain_coroutine_id = drain_co_id;
            const auto queue_wait_ns = QueueWaitNs(enqueued_ns, now);
            slot.max_queue_wait_ns = std::max(slot.max_queue_wait_ns, queue_wait_ns);
            slot.total_queue_wait_ns += std::min(queue_wait_ns,
                                                 std::numeric_limits<std::uint64_t>::max() - slot.total_queue_wait_ns);
            if (count_enqueue) {
                ++slot.enqueued_samples;
            }
            sampled_ns = now;
        });
    return sampled_ns;
}

}

}

#endif
