/**
 * AC25：OrderedSession 发送侧协议，不验证本地串行队列。
 * 用例在受管协程中执行；并发用屏障构造同时进入。
 */
#define BOOST_TEST_MAIN
#define BOOST_TEST_NO_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/framework/OrderedSession.hpp>
#include <bbt/framework/OrderedTypes.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/ErrorDomainRule.hpp>

namespace fw = bbt::framework;
namespace inf = bbt::infra;

namespace {

fw::OrderedGrant MakeGrant(const std::string& tag) {
    fw::OrderedGrant g;
    g.service = "svc." + tag;
    g.actor_key = "actor." + tag;
    g.producer_id = "producer." + tag;
    g.producer_epoch = "pepoch." + tag;
    g.receiver_epoch = "repoch." + tag;
    g.peer_principal = "peer." + tag;
    return g;
}

fw::OrderedTicket::BoundContent MakeContent(const std::string& tag) {
    fw::OrderedTicket::BoundContent c;
    c.service = "svc";
    c.method = "method." + tag;
    c.actor_key = "actor";
    c.custom = "custom." + tag;
    c.request_bytes = "bytes." + tag;
    return c;
}

const std::string* DetailValue(const fw::Error& e, const std::string& key) {
    for (const auto& kv : e.details) {
        if (kv.first == key)
            return &kv.second;
    }
    return nullptr;
}

}

BOOST_AUTO_TEST_SUITE(framework_f2b1)

/**
 * 用例 1：序号从 1 单调递增、无重复、无跳号。
 */
BOOST_AUTO_TEST_CASE(sequence_starts_at_one_and_monotonic) {
    auto s = fw::OrderedSession::Open(MakeGrant("t1"));
    BOOST_REQUIRE(s);
    std::set<std::string> ids;
    for (std::uint64_t i = 1; i <= 64; ++i) {
        auto r = s.value()->prepare();
        BOOST_REQUIRE(r);
        BOOST_CHECK_EQUAL(r.value().sequence(), i);
        BOOST_CHECK(!r.value().request_id().empty());
        ids.insert(r.value().request_id());
        /**
         * 已准备未发送可被表达
         */
        BOOST_CHECK(!s.value()->IsTicketSent(r.value()));
    }
    BOOST_CHECK_EQUAL(ids.size(), 64u);
}

/**
 * 用例 2：prepare 并发——屏障放行后同时分配，序号两两不同、
 * request_id 两两不同、序号集合恰为 1..N。
 */
BOOST_AUTO_TEST_CASE(prepare_concurrent_unique_and_dense) {
    constexpr int kTasks = 8;
    constexpr int kPerTask = 32;
    constexpr std::uint64_t kTotal =
        static_cast<std::uint64_t>(kTasks) * kPerTask;

    auto s = fw::OrderedSession::Open(MakeGrant("t2")).value();
    auto start = bbt::co::sync::CoSignal::Create();
    auto done = bbt::co::sync::CoSignal::Create();
    std::atomic<int> arriving{kTasks};
    std::atomic<int> remaining{kTasks};
    std::vector<std::vector<std::pair<std::uint64_t, std::string>>> out(kTasks);
    std::atomic<int> failures{0};
    bbt::co::WaitOptions wait;
    wait.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (int t = 0; t < kTasks; ++t) {
        bbtco [&, t, start, done]() {
            if (--arriving == 0)
                start->Notify();
            if (bbt_co_await start->Wait(wait) != bbt::co::WaitStatus::Completed)
                std::terminate();
            for (int k = 0; k < kPerTask; ++k) {
                auto r = s->prepare();
                if (!r) {
                    ++failures;
                    continue;
                }
                out[t].emplace_back(r.value().sequence(), r.value().request_id());
            }
            if (--remaining == 0)
                done->Notify();
        };
    }
    if (bbt_co_await done->Wait(wait) != bbt::co::WaitStatus::Completed)
        std::terminate();

    BOOST_CHECK_EQUAL(failures.load(), 0);
    std::vector<std::uint64_t> seqs;
    std::set<std::string> ids;
    for (const auto& v : out) {
        for (const auto& [sequence, request_id] : v) {
            seqs.push_back(sequence);
            ids.insert(request_id);
        }
    }
    BOOST_CHECK_EQUAL(seqs.size(), kTotal);
    BOOST_CHECK_EQUAL(ids.size(), kTotal);
    std::sort(seqs.begin(), seqs.end());
    for (std::uint64_t i = 0; i < kTotal; ++i) {
        /**
         * 恰为 1..N，无重无跳
         */
        BOOST_CHECK_EQUAL(seqs[i], i + 1);
    }
}

/**
 * 用例 3：同一票据重发同一请求 → 允许；复用票据发不同内容 →
 * SequenceConflict（RemoteError + domain="framework.actor"）。
 */
BOOST_AUTO_TEST_CASE(ticket_resend_same_request_conflict_rejected) {
    auto s = fw::OrderedSession::Open(MakeGrant("t3")).value();
    auto stamp = s->prepare().value();
    const auto content = MakeContent("a");

    BOOST_CHECK(!s->IsTicketSent(stamp));
    /**
     * 首次发送绑定
     */
    BOOST_CHECK(s->BindForSend(stamp, content));
    BOOST_CHECK(s->IsTicketSent(stamp));
    /**
     * 重发同一请求
     */
    BOOST_CHECK(s->BindForSend(stamp, content));

    auto other = content;
    other.request_bytes = "different-bytes";
    auto bad = s->BindForSend(stamp, other);
    BOOST_REQUIRE(!bad);
    BOOST_CHECK(bad.error().code == fw::ErrorCode::RemoteError);
    BOOST_CHECK_EQUAL(bad.error().domain, "framework.actor");
    BOOST_CHECK_EQUAL(bad.error().domain_code, "SequenceConflict");

    /**
     * 任一边界字段不同均属不同请求
     */
    auto m = content;
    m.method = "m2";
    BOOST_CHECK(!s->BindForSend(stamp, m));
    auto a = content;
    a.actor_key = "actor2";
    BOOST_CHECK(!s->BindForSend(stamp, a));
    auto cu = content;
    cu.custom = "custom2";
    BOOST_CHECK(!s->BindForSend(stamp, cu));
    auto sv = content;
    sv.service = "svc2";
    BOOST_CHECK(!s->BindForSend(stamp, sv));
}

/**
 * 用例 4：序号不回绕——计数器置于 UINT64_MAX 附近，耗尽后 prepare
 * 明确失败而非回绕到小序号。
 */
BOOST_AUTO_TEST_CASE(sequence_never_wraps) {
    const std::uint64_t kMax = std::numeric_limits<std::uint64_t>::max();
    auto s = fw::OpenOrderedSessionForTest(MakeGrant("t4"), kMax - 1);
    BOOST_REQUIRE(s);
    auto p1 = s.value()->prepare();
    BOOST_REQUIRE(p1);
    BOOST_CHECK_EQUAL(p1.value().sequence(), kMax - 1);
    auto p2 = s.value()->prepare();
    BOOST_REQUIRE(p2);
    BOOST_CHECK_EQUAL(p2.value().sequence(), kMax);
    auto p3 = s.value()->prepare();
    /**
     * 明确失败
     */
    BOOST_CHECK(!p3);
    BOOST_CHECK(p3.error().code == fw::ErrorCode::InternalError);
    auto p4 = s.value()->prepare();
    /**
     * 持续失败，不回绕
     */
    BOOST_CHECK(!p4);

    /**
     * 起始序号 0 属非法注入
     */
    BOOST_CHECK(!fw::OpenOrderedSessionForTest(MakeGrant("t4b"), 0));
}

/**
 * 用例 5：同一授权流进程内至多一个发送实例——同一完整 grant 重复
 * Open 返回同一共享会话；流标识相同但 grant 冲突 → StreamRejected；
 * 会话销毁后 grant 释放，可重开且序号重起。
 */
BOOST_AUTO_TEST_CASE(one_sender_per_grant) {
    const auto g = MakeGrant("t5");
    auto r1 = fw::OrderedSession::Open(g);
    BOOST_REQUIRE(r1);
    auto r2 = fw::OrderedSession::Open(g);
    BOOST_REQUIRE(r2);

    /* 共享同一底层序号与绑定状态。 */
    auto s1 = r1.value()->prepare();
    BOOST_REQUIRE(s1);
    BOOST_CHECK_EQUAL(s1.value().sequence(), 1u);
    auto s2 = r2.value()->prepare();
    BOOST_REQUIRE(s2);
    BOOST_CHECK_EQUAL(s2.value().sequence(), 2u);
    BOOST_REQUIRE(r2.value()->BindForSend(s1.value(), MakeContent("t5")));
    BOOST_CHECK(r1.value()->IsTicketSent(s1.value()));

    auto conflict = g;
    conflict.peer_principal = "other-peer";
    auto rc = fw::OrderedSession::Open(conflict);
    BOOST_REQUIRE(!rc);
    BOOST_CHECK(rc.error().code == fw::ErrorCode::RemoteError);
    BOOST_CHECK_EQUAL(rc.error().domain, "framework.actor");
    BOOST_CHECK_EQUAL(rc.error().domain_code, "StreamRejected");

    /**
     * 不同流标识 → 独立会话、独立序号空间
     */
    auto ro = fw::OrderedSession::Open(MakeGrant("t5b"));
    BOOST_REQUIRE(ro);
    BOOST_CHECK(!ro.value()->IsTicketSent(s1.value()));
    BOOST_CHECK_EQUAL(ro.value()->prepare().value().sequence(), 1u);

    /**
     * 释放全部引用后 grant 解除占用，重开得到新实例
     */
    fw::OrderedSession::SPtr keep = r1.value();
    auto r3 = fw::OrderedSession::Open(g);
    BOOST_REQUIRE(r3);

    /**
     * 仍有存活实例 → 共享同一序号空间
     */
    BOOST_CHECK_EQUAL(r3.value()->prepare().value().sequence(), 3u);
    keep.reset();
    r1.value().reset();
    r2.value().reset();
    r3.value().reset();
    auto r4 = fw::OrderedSession::Open(g);
    BOOST_REQUIRE(r4);
    BOOST_CHECK_EQUAL(r4.value()->prepare().value().sequence(), 1u);
}

/**
 * 用例 6：首次发送不得跳过未发送票据——越序首发
 * 本地拒绝 SequenceGap 并给出 expected_sequence；按序补齐后可发；
 * 已发送票据的重发不受水位影响。
 */
BOOST_AUTO_TEST_CASE(first_send_cannot_skip_unsent_ticket) {
    auto s = fw::OrderedSession::Open(MakeGrant("t6")).value();
    auto t1 = s->prepare().value();
    auto t2 = s->prepare().value();
    auto t3 = s->prepare().value();
    const auto content = MakeContent("x");

    /**
     * 跳过 1、2 → SequenceGap
     */
    auto g1 = s->BindForSend(t3, content);
    BOOST_REQUIRE(!g1);
    BOOST_CHECK_EQUAL(g1.error().domain_code, "SequenceGap");
    const auto* e1 = DetailValue(g1.error(), "expected_sequence");
    BOOST_REQUIRE(e1 != nullptr);
    BOOST_CHECK_EQUAL(*e1, "1");
    /**
     * 未发出
     */
    BOOST_CHECK(!s->IsTicketSent(t3));

    BOOST_CHECK(s->BindForSend(t1, content));
    /**
     * t2 仍未发 → 仍拒绝
     */
    auto g2 = s->BindForSend(t3, content);
    BOOST_REQUIRE(!g2);
    BOOST_CHECK_EQUAL(g2.error().domain_code, "SequenceGap");
    const auto* e2 = DetailValue(g2.error(), "expected_sequence");
    BOOST_REQUIRE(e2 != nullptr);
    BOOST_CHECK_EQUAL(*e2, "2");

    BOOST_CHECK(s->BindForSend(t2, content));
    BOOST_CHECK(s->BindForSend(t3, content));
    /**
     * 重发旧票不受水位限制
     */
    BOOST_CHECK(s->BindForSend(t1, content));
}

/**
 * 用例 7：六个 domain_code 与契约的 domain_code 表逐字一致。
 */
BOOST_AUTO_TEST_CASE(domain_code_constants_match_contract) {
    BOOST_CHECK_EQUAL(std::string(fw::ordered_domain_code::kSequenceGap),
                      "SequenceGap");
    BOOST_CHECK_EQUAL(std::string(fw::ordered_domain_code::kInProgress),
                      "InProgress");
    BOOST_CHECK_EQUAL(std::string(fw::ordered_domain_code::kSequenceConflict),
                      "SequenceConflict");
    BOOST_CHECK_EQUAL(std::string(fw::ordered_domain_code::kResultExpired),
                      "ResultExpired");
    BOOST_CHECK_EQUAL(
        std::string(fw::ordered_domain_code::kOrderedStampRequired),
        "OrderedStampRequired");
    BOOST_CHECK_EQUAL(std::string(fw::ordered_domain_code::kStreamRejected),
                      "StreamRejected");
    BOOST_CHECK_EQUAL(std::string(fw::kOrderedErrorDomain), "framework.actor");
}

/**
 * 用例 8：actor 域专属语义校验在 framework 边界的归属回归。
 * infra::ValidateErrorDetails 只做通用结构校验，不再拒绝非法 actor 键；
 * framework 边界（ValidateErrorAtBoundary）必须维持旧版拒绝集：
 * 合法 actor 错误通过、非 actor 合法扩展通过、跨域写保留键拒绝、
 * 保留键非法值拒绝、非法编码/重复键/越界长度仍拒绝。
 */
BOOST_AUTO_TEST_CASE(error_domain_rules_at_framework_boundary) {
    using fw::ValidateErrorAtBoundary;
    using fw::ValidateErrorDomainRules;

    /**
     * 正常 actor 错误：域归属正确 + 无符号十进制 → 通过
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError, "gap");
        e.domain = std::string(fw::kErrorDomainFrameworkActor);
        e.domain_code = fw::ordered_domain_code::kSequenceGap;
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "7"}};
        auto r = ValidateErrorAtBoundary(e);
        BOOST_CHECK(r);
    }

    /**
     * 合法非 actor 扩展：自定义域 + 自定义键 → 通过（不被 actor 规则误伤）
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError, "app");
        e.domain = "app.billing";
        e.details = {{"invoice_id", "INV-1"}, {"attempt", "2"}};
        BOOST_CHECK(ValidateErrorAtBoundary(e));
    }

    /**
     * 非法值：actor 域的 expected_sequence 非无符号十进制 → 拒绝
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError, "gap");
        e.domain = std::string(fw::kErrorDomainFrameworkActor);
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "x7"}};
        auto r = ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!r);
        BOOST_CHECK(r.error().code == fw::ErrorCode::ProtocolError);
    }

    /**
     * 跨域写保留键：infra 域/其他域携带 expected_sequence → 拒绝
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::ProtocolError, "x");
        e.domain = std::string(bbt::infra::kErrorDomainInfra);
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "7"}};
        auto r = ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!r);
        BOOST_CHECK(r.error().code == fw::ErrorCode::ProtocolError);
    }

    /**
     * 结构违规仍由 infra 通用层拒绝：重复键 / 非法 UTF-8 / 越界长度
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError, "s");
        e.domain = std::string(fw::kErrorDomainFrameworkActor);
        e.details = {{"a", "1"}, {"a", "2"}};
        auto r = ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!r);
        BOOST_CHECK(r.error().code == fw::ErrorCode::ProtocolError);

        e.details = {{"k", "\xff\xfe"}};
        r = ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!r);

        e.details = {{std::string(65, 'k'), "v"}};
        r = ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!r);
    }

    /**
     * 分层确认：同一非法 actor 错误，infra 通用层不再拒绝、
     * framework 边界仍拒绝——旧版拒绝集没有因迁移被静默放宽。
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError, "gap");
        e.domain = std::string(fw::kErrorDomainFrameworkActor);
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "x7"}};
        BOOST_CHECK(bbt::infra::ValidateErrorDetails(e));
        BOOST_CHECK(!ValidateErrorDomainRules(e));
        BOOST_CHECK(!ValidateErrorAtBoundary(e));
    }
}

/**
 * 用例 9：V2 回复边界的错误降级回归。
 *
 * V2 没有 HTTP 头通道：错误随 RESPONSE 帧的 error 分支（RpcError）传输，
 * 边界处唯一的降级判定是 ValidateErrorAtBoundary——framework 的入站回复
 * 边界（RpcBridge/InfraHttpHost）在发布终态前调用同一函数。因此这里直接
 * 断言该边界的产出，不再伪造 header 映射：
 * a) actor 域非法 expected_sequence → 降级为 ProtocolError，且降级后的
 * 错误体不携带原始非法值/保留键/原 domain_code；
 * b) 跨域携带保留键 → 同样降级；
 * c) 合法 actor 错误 → code/domain/domain_code/message/details 原样通过
 * （V2 error 分支承载 details，与 V1 header 通道不同）。
 */
BOOST_AUTO_TEST_CASE(reply_boundary_downgrades_invalid_error) {
    /**
     * a) actor 域非法 expected_sequence：边界必须降级且不泄露原值
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError,
                                    "actor gap detail");
        e.domain = std::string(fw::kErrorDomainFrameworkActor);
        e.domain_code = fw::ordered_domain_code::kSequenceGap;
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "x7"}};

        const auto valid = fw::ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!valid);
        const auto& downgraded = valid.error();
        BOOST_CHECK(downgraded.code == fw::ErrorCode::ProtocolError);
        /**
         * 降级后是通用 ProtocolError：不保留原 domain/domain_code/details
         */
        BOOST_CHECK(downgraded.details.empty());
        BOOST_CHECK(downgraded.domain_code.empty());
        BOOST_CHECK(downgraded.message.find("x7") == std::string::npos);
        BOOST_CHECK(downgraded.message.find("expected_sequence") ==
                    std::string::npos);
        BOOST_CHECK(downgraded.message.find("actor gap detail") ==
                    std::string::npos);
        /**
         * 原始错误对象不被就地改写（降级是返回值语义）。
         */
        BOOST_CHECK_EQUAL(e.domain_code, fw::ordered_domain_code::kSequenceGap);
        BOOST_CHECK_EQUAL(e.details.size(), 1u);
    }

    /**
     * b) 跨域携带保留键：infra 域错误带 expected_sequence → 边界降级
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::ProtocolError, "x");
        e.domain = std::string(bbt::infra::kErrorDomainInfra);
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "7"}};

        const auto valid = fw::ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(!valid);
        BOOST_CHECK(valid.error().code == fw::ErrorCode::ProtocolError);
        BOOST_CHECK(valid.error().details.empty());
    }

    /**
     * c) 合法 actor 错误：边界不回归——字段与 details 原样通过
     */
    {
        fw::Error e = fw::MakeError(fw::ErrorCode::RemoteError, "gap msg");
        e.domain = std::string(fw::kErrorDomainFrameworkActor);
        e.domain_code = fw::ordered_domain_code::kSequenceGap;
        e.details = {{std::string(fw::kErrorDetailExpectedSequence), "42"}};

        const auto valid = fw::ValidateErrorAtBoundary(e);
        BOOST_REQUIRE(valid);
        BOOST_CHECK(e.code == fw::ErrorCode::RemoteError);
        BOOST_CHECK_EQUAL(e.domain, "framework.actor");
        BOOST_CHECK_EQUAL(e.domain_code, "SequenceGap");
        BOOST_CHECK_EQUAL(e.message, "gap msg");
        BOOST_REQUIRE_EQUAL(e.details.size(), 1u);
        BOOST_CHECK_EQUAL(e.details[0].second, "42");
    }
}

/**
 * 用例 10：票据副本寿命——副本共享同一票据，放掉一份不影响同内容重试，
 * 换内容仍 SequenceConflict（绑定内容未被副本释放带走）；放掉最后一份后
 * 票据连同其重试内容随共享 State 消亡，会话不持有票据、水位不失，
 * 同会话下一张仍按序签发并绑定。绑定存储的分配器层回收观察不在公开面内，
 * 由仓外独立最小探针承担，共用测试不塞全局分配钩子。
 */
BOOST_AUTO_TEST_CASE(bound_stamp_copy_release_allows_next_bind) {
    auto s = fw::OrderedSession::Open(MakeGrant("t10")).value();
    const auto content = MakeContent("life");
    std::optional<fw::OrderedStamp> stamp;
    {
        auto first = s->prepare().value();
        BOOST_CHECK_EQUAL(first.sequence(), 1u);
        BOOST_CHECK(s->BindForSend(first, content));
        /**
         * 复制已绑定 stamp；first 在作用域末消亡（放掉一份副本）
         */
        stamp = first;
    }
    /**
     * 少了一份副本：同内容重试仍命中同一票据的既有绑定
     */
    {
        auto copy = *stamp;
        BOOST_CHECK(s->BindForSend(*stamp, content));
        auto other = content;
        other.request_bytes = "other-request-after-copy-release";
        auto bad = s->BindForSend(copy, other);
        BOOST_REQUIRE(!bad);
        BOOST_CHECK_EQUAL(bad.error().domain_code, "SequenceConflict");
    }
    /**
     * 放掉最后一份：会话存活、水位不失——下一张仍按 2 签发并绑定
     */
    stamp.reset();
    auto next = s->prepare().value();
    BOOST_CHECK_EQUAL(next.sequence(), 2u);
    BOOST_CHECK(s->BindForSend(next, content));
    BOOST_CHECK(s->IsTicketSent(next));
}

/**
 * 用例 11：另一活会话拒绝非本会话签发的票据——InvalidArgument（本地
 * 参数错误，非 actor 域远端错误）；IsTicketSent 对外会话始终 false
 * （含签发方已绑定之后）；拒绝不推进外会话自己的首次绑定水位。
 */
BOOST_AUTO_TEST_CASE(foreign_session_rejects_stamp_without_watermark_move) {
    auto issuer = fw::OrderedSession::Open(MakeGrant("t11a")).value();
    auto foreign = fw::OrderedSession::Open(MakeGrant("t11b")).value();
    auto stamp = issuer->prepare().value();
    auto own1 = foreign->prepare().value();
    auto own2 = foreign->prepare().value();
    const auto content = MakeContent("foreign");

    BOOST_CHECK(!foreign->IsTicketSent(stamp));
    auto rej = foreign->BindForSend(stamp, content);
    BOOST_REQUIRE(!rej);
    BOOST_CHECK(rej.error().code == fw::ErrorCode::InvalidArgument);
    BOOST_CHECK(rej.error().domain != std::string(fw::kOrderedErrorDomain));
    /**
     * 拒绝未在签发方或外会话侧产生任何绑定
     */
    BOOST_CHECK(!issuer->IsTicketSent(stamp));
    BOOST_CHECK(!foreign->IsTicketSent(stamp));

    /**
     * 拒绝未推进外会话水位：own2 越序首发仍报 SequenceGap，expected 仍为 1
     */
    auto gap = foreign->BindForSend(own2, content);
    BOOST_REQUIRE(!gap);
    BOOST_CHECK_EQUAL(gap.error().domain_code, "SequenceGap");
    const auto* expected = DetailValue(gap.error(), "expected_sequence");
    BOOST_REQUIRE(expected != nullptr);
    BOOST_CHECK_EQUAL(*expected, "1");

    /**
     * 外会话自身按序首发正常；签发方绑定后，外会话视角仍恒 false
     */
    BOOST_CHECK(foreign->BindForSend(own1, content));
    BOOST_CHECK(foreign->IsTicketSent(own1));
    BOOST_CHECK(issuer->BindForSend(stamp, content));
    BOOST_CHECK(issuer->IsTicketSent(stamp));
    BOOST_CHECK(!foreign->IsTicketSent(stamp));
}

/**
 * 用例 12：序号 1 的未绑定票据副本全部丢弃后首发 2——弃票不补缺号、
 * 水位不动：SequenceGap、expected_sequence 仍为 1、票据未绑定；
 * 拒绝本身也不推进水位（重试仍报同一缺口）。
 */
BOOST_AUTO_TEST_CASE(discarded_unbound_ticket_leaves_gap_at_one) {
    auto s = fw::OrderedSession::Open(MakeGrant("t12")).value();
    const auto content = MakeContent("gap");
    std::optional<fw::OrderedStamp> t2;
    {
        auto t1 = s->prepare().value();
        BOOST_CHECK_EQUAL(t1.sequence(), 1u);
        /**
         * 一份副本先消亡；作用域结束时 t1 最后一份消亡——该票从未绑定
         */
        {
            auto t1_copy = t1;
            BOOST_CHECK_EQUAL(t1_copy.sequence(), 1u);
        }
        t2 = s->prepare().value();
    }
    BOOST_CHECK_EQUAL(t2->sequence(), 2u);

    auto gap = s->BindForSend(*t2, content);
    BOOST_REQUIRE(!gap);
    BOOST_CHECK_EQUAL(gap.error().domain_code, "SequenceGap");
    const auto* expected = DetailValue(gap.error(), "expected_sequence");
    BOOST_REQUIRE(expected != nullptr);
    BOOST_CHECK_EQUAL(*expected, "1");
    BOOST_CHECK(!s->IsTicketSent(*t2));

    /**
     * 拒绝不推进水位：同一票据重试仍报 expected 1 且未绑定
     */
    auto again = s->BindForSend(*t2, content);
    BOOST_REQUIRE(!again);
    BOOST_CHECK_EQUAL(again.error().domain_code, "SequenceGap");
    const auto* expected_again = DetailValue(again.error(), "expected_sequence");
    BOOST_REQUIRE(expected_again != nullptr);
    BOOST_CHECK_EQUAL(*expected_again, "1");
    BOOST_CHECK(!s->IsTicketSent(*t2));
}

BOOST_AUTO_TEST_SUITE_END()

void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    return boost::unit_test::unit_test_main(&init_unit_test_suite, argc, argv);
}

BBTCO_MAIN_WITH_SETUP_AND_ARGS()
