/**
 * DynamicRouteTable 实现：锁内整体替换不可变快照，数据面只读。
 *
 * 不在此层发任何注册中心请求，也不缓存「失败」：provider 只在拿到权威结果时
 * Replace，查询失败什么都不做——last-known-good 仍按 observed_at 在
 * stale_limit 内可用，失败不刷新新鲜度。
 */

#include <bbt/framework/DynamicRouteTable.hpp>

#include <algorithm>
#include <mutex>
#include <unordered_map>
#include <utility>

namespace bbt::framework {

namespace {

std::string RouteKey(std::string_view service) {
    return std::string(service);
}

}

struct DynamicRouteTable::State {
    struct Entry {
        DynamicRouteSnapshot snapshot;
        std::size_t next{0};
        bool unavailable{false};
    };

    std::mutex mutex;

    /* Resolve 也在锁下推进 round-robin 游标。 */
    std::unordered_map<std::string, Entry> entries;
};

DynamicRouteTable::DynamicRouteTable(std::chrono::milliseconds stale_limit)
    : m_stale_limit(stale_limit), m_state(std::make_unique<State>()) {}

DynamicRouteTable::~DynamicRouteTable() = default;

result<void> DynamicRouteTable::Replace(
    std::string service, std::uint64_t revision,
    std::vector<std::string> endpoints) {
    if (service.empty())
        return result<void>::err(
            MakeError(ErrorCode::InvalidArgument,
                      "DynamicRouteTable::Replace: empty service name"));
    for (const auto& ep : endpoints) {
        if (ep.empty())
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument,
                "DynamicRouteTable::Replace: service '" + service +
                    "' has endpoint with empty endpoint"));
    }
    /**
     * 去重保序：同一 endpoint 重复出现只保留一份，否则 round-robin 会偏向它。
     */
    std::vector<std::string> unique;
    unique.reserve(endpoints.size());
    for (auto& ep : endpoints) {
        if (std::find(unique.begin(), unique.end(), ep) == unique.end())
            unique.push_back(std::move(ep));
    }

    DynamicRouteSnapshot fresh{revision, std::chrono::steady_clock::now(), std::move(unique)};

    std::lock_guard<std::mutex> lk(m_state->mutex);
    auto& entry = m_state->entries[std::move(service)];
    const bool same_view = entry.snapshot.endpoints == fresh.endpoints;
    entry.snapshot = std::move(fresh);
    if (!same_view)
        entry.next = 0;
    entry.unavailable = false;
    return result<void>::ok();
}

result<std::string> DynamicRouteTable::Resolve(
    std::string_view service) const {
    const std::string key = RouteKey(service);
    std::lock_guard<std::mutex> lk(m_state->mutex);
    const auto it = m_state->entries.find(key);
    if (it == m_state->entries.end())
        return result<std::string>::err(MakeError(
            ErrorCode::NotFound,
            "DynamicRouteTable::Resolve: service '" + key +
                "' is not published by any provider"));
    auto& entry = it->second;
    if (entry.unavailable)
        return result<std::string>::err(MakeError(
            ErrorCode::RuntimeUnavailable,
            "DynamicRouteTable::Resolve: service '" + key +
                "' view was marked unavailable"));
    if (entry.snapshot.endpoints.empty())
        return result<std::string>::err(MakeError(
            ErrorCode::NotFound,
            "DynamicRouteTable::Resolve: service '" + key +
                "' currently has no healthy instance"));
    const auto age =
        std::chrono::steady_clock::now() - entry.snapshot.observed_at;
    if (age > m_stale_limit)
        return result<std::string>::err(MakeError(
            ErrorCode::RuntimeUnavailable,
            "DynamicRouteTable::Resolve: service '" + key +
                "' view is stale (no successful discovery within " +
                std::to_string(m_stale_limit.count()) + "ms)"));
    const std::size_t index = entry.next++ % entry.snapshot.endpoints.size();
    return result<std::string>::ok(
        entry.snapshot.endpoints[index]);
}

void DynamicRouteTable::MarkUnavailable(std::string_view service) noexcept {
    const std::string key = RouteKey(service);
    std::lock_guard<std::mutex> lk(m_state->mutex);
    const auto it = m_state->entries.find(key);
    if (it == m_state->entries.end())
        return;
    it->second.unavailable = true;
    it->second.snapshot.endpoints.clear();
}

bool DynamicRouteTable::HasService(std::string_view service) const noexcept {
    const std::string key = RouteKey(service);
    std::lock_guard<std::mutex> lk(m_state->mutex);
    return m_state->entries.count(key) != 0;
}

}
