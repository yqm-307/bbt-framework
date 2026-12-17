#include <bbt/framework/internal/RequestScope.hpp>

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

void EraseScopeEntry(std::uint64_t co_id, std::uint64_t token) {
    auto it = g_co_scopes.find(co_id);
    if (it == g_co_scopes.end())
        return;
    auto& stack = it->second;
    for (auto e = stack.rbegin(); e != stack.rend(); ++e) {
        if (e->token == token) {
            stack.erase(std::next(e).base());
            break;
        }
    }
    if (stack.empty())
        g_co_scopes.erase(it);
}

}

RequestScope::RequestScope(std::shared_ptr<const RequestContext> ctx)
    : ctx_(std::move(ctx)), co_id_(bbt::coroutine::GetLocalCoroutineId()) {
    if (!ctx_ || co_id_ == 0)
        return;
    token_ = g_next_scope_token.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lk(g_scope_mtx);
    g_co_scopes[co_id_].push_back(ScopeEntry{token_, ctx_});
}

RequestScope::~RequestScope() {
    if (!ctx_ || co_id_ == 0 || token_ == 0)
        return;
    std::lock_guard<std::mutex> lk(g_scope_mtx);
    EraseScopeEntry(co_id_, token_);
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
