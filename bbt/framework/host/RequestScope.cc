#include <bbt/framework/internal/RequestScope.hpp>

#include <algorithm>
#include <atomic>
#include <iterator>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

namespace bbt::framework {
namespace {

struct ScopeEntry {
    std::uint64_t token;
    std::shared_ptr<const RequestContext> ctx;
};

std::atomic<std::uint64_t> g_next_scope_token{1};
std::mutex g_scope_mtx;

/* 按协程 id 索引；跨 worker 迁移时 id 不变。 */
std::unordered_map<std::uint64_t, std::vector<ScopeEntry>> g_co_scopes;

/* 与 g_co_scopes 一起受 g_scope_mtx 保护；active_coroutines 在读取时取表大小。 */
RequestScopeStats g_scope_stats;

void EraseScopeEntry(std::uint64_t co_id, std::uint64_t token) {
    auto it = g_co_scopes.find(co_id);
    if (it == g_co_scopes.end())
        return;
    auto& stack = it->second;
    for (auto e = stack.rbegin(); e != stack.rend(); ++e) {
        if (e->token == token) {
            stack.erase(std::next(e).base());
            --g_scope_stats.active_scopes;
            ++g_scope_stats.exited_total;
            break;
        }
    }
    if (stack.empty())
        g_co_scopes.erase(it);
}

}

RequestScope::RequestScope(std::shared_ptr<const RequestContext> ctx, [[maybe_unused]] RequestScopeDiagMeta diag_meta)
    : ctx_(std::move(ctx)), co_id_(bbt::coroutine::GetLocalCoroutineId())
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
      ,
      m_diag_flag(0)
#endif
{
    std::lock_guard<std::mutex> lk(g_scope_mtx);
    if (!ctx_ || co_id_ == 0) {
        ++g_scope_stats.ignored_invalid_total;
        return;
    }
    token_ = g_next_scope_token.fetch_add(1, std::memory_order_relaxed);
    auto [it, inserted] = g_co_scopes.try_emplace(co_id_);
    try {
        it->second.push_back(ScopeEntry{token_, ctx_});
    } catch (...) {
        if (inserted)
            g_co_scopes.erase(it);
        throw;
    }
    ++g_scope_stats.entered_total;
    g_scope_stats.peak_active_scopes = std::max(g_scope_stats.peak_active_scopes, ++g_scope_stats.active_scopes);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (const auto diag_gen = diagnostics::detail::ActiveGeneration(); diag_gen != 0) {
        const auto& stack = it->second;
        const auto parent_token = stack.size() > 1 ? stack[stack.size() - 2].token : 0;
        const std::string_view actor_key = ctx_->actor_key ? std::string_view(*ctx_->actor_key) : std::string_view{};
        diag_token_ = diagnostics::detail::RecordRelationBegin(
            diag_gen, diagnostics::RelationKind::RequestScopeBinding, diagnostics::RelationPhase::Active,
            diag_meta.service_name, diag_meta.service_generation, {}, 0, token_, parent_token, 0, co_id_,
            ctx_->request_id, actor_key, 0, false, nullptr, diag_meta.local_attempt_id);
    }
#endif
}

RequestScope::~RequestScope() {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (diag_token_.valid())
        diagnostics::detail::RecordRelationEnd(diag_token_, diagnostics::RelationPhase::Released);
#endif
    if (!ctx_ || co_id_ == 0 || token_ == 0)
        return;
    std::lock_guard<std::mutex> lk(g_scope_mtx);
    EraseScopeEntry(co_id_, token_);
}

RequestScopeStats GetRequestScopeStats() noexcept {
    std::lock_guard<std::mutex> lk(g_scope_mtx);
    auto stats = g_scope_stats;
    stats.active_coroutines = g_co_scopes.size();
    return stats;
}

result<std::shared_ptr<const RequestContext>> CurrentRequestContext() {
    const auto co_id = bbt::coroutine::GetLocalCoroutineId();
    if (co_id == 0)
        return result<std::shared_ptr<const RequestContext>>::err(MakeError(
            ErrorCode::InvalidContext, "request context requires a managed coroutine"));
    std::lock_guard<std::mutex> lk(g_scope_mtx);
    auto it = g_co_scopes.find(co_id);
    if (it != g_co_scopes.end() && !it->second.empty())
        return result<std::shared_ptr<const RequestContext>>::ok(it->second.back().ctx);
    return result<std::shared_ptr<const RequestContext>>::err(MakeError(
        ErrorCode::InvalidContext,
        "no managed request context bound to current coroutine"));
}

}
