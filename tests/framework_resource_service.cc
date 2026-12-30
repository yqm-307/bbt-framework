/**
 * 联合 live 验收的业务 Service 实现——独立 TU，只 include 公开头 + stdlib。
 * 本文件的 include 闭包必须不含框架内部头与第三方 driver；
 * runner 以编译器 -H 记录并断言（logs/service-include-closure.txt）。
 */
#include "framework_resource_service.hpp"

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <bbt/infra/mongo/Bson.hpp>

namespace fw8test {

namespace {

using Clock = std::chrono::steady_clock;

/**
 * ── BSON 裸字节编解码（Document 是 owning bytes；只处理本业务用到的
 * 最小元素：string 与 int32，含一层 $set 嵌入文档）──
 */
void PutI32(std::vector<std::uint8_t>& b, std::int32_t v) {
    for (int i = 0; i < 4; ++i)
        b.push_back(static_cast<std::uint8_t>((v >> (8 * i)) & 0xFF));
}
std::int32_t ReadI32(const std::vector<std::uint8_t>& b, std::size_t pos) {
    return static_cast<std::int32_t>(
        static_cast<std::uint32_t>(b[pos]) |
        (static_cast<std::uint32_t>(b[pos + 1]) << 8) |
        (static_cast<std::uint32_t>(b[pos + 2]) << 16) |
        (static_cast<std::uint32_t>(b[pos + 3]) << 24));
}

struct BsonBuilder {
    std::vector<std::uint8_t> m_body;
    void _Key(std::string_view k) {
        m_body.insert(m_body.end(), k.begin(), k.end());
        m_body.push_back(0x00);
    }
    void Str(std::string_view k, std::string_view v) {
        /**
         * string
         */
        m_body.push_back(0x02);
        _Key(k);
        PutI32(m_body, static_cast<std::int32_t>(v.size() + 1));
        m_body.insert(m_body.end(), v.begin(), v.end());
        m_body.push_back(0x00);
    }
    void Doc(std::string_view k, const BsonBuilder& sub) {
        /**
         * embedded document
         */
        m_body.push_back(0x03);
        _Key(k);
        const auto d = sub.Finish();
        m_body.insert(m_body.end(), d.Bytes().begin(), d.Bytes().end());
    }
    inf::mongo::Document Finish() const {
        std::vector<std::uint8_t> bytes;
        PutI32(bytes, static_cast<std::int32_t>(m_body.size() + 5));
        bytes.insert(bytes.end(), m_body.begin(), m_body.end());
        bytes.push_back(0x00);
        return inf::mongo::Document{std::move(bytes)};
    }
};

inf::mongo::Document DocId(std::string_view id) {
    BsonBuilder b;
    b.Str("_id", id);
    return b.Finish();
}
inf::mongo::Document DocIdV(std::string_view id, std::string_view v) {
    BsonBuilder b;
    b.Str("_id", id);
    b.Str("v", v);
    return b.Finish();
}
inf::mongo::Document DocSetV(std::string_view v) {
    BsonBuilder inner;
    inner.Str("v", v);
    BsonBuilder b;
    b.Doc("$set", inner);
    return b.Finish();
}

/**
 * 读取顶层 string 字段（本业务只写入 string/int32；其他类型不出现）。
 */
std::optional<std::string> ReadStrField(
    const inf::mongo::Document& d, std::string_view key) {
    const auto& b = d.Bytes();
    if (b.size() < 5)
        return std::nullopt;
    std::size_t pos = 4;
    while (pos < b.size() && b[pos] != 0x00) {
        const std::uint8_t type = b[pos++];
        std::string name;
        while (pos < b.size() && b[pos] != 0x00)
            name.push_back(static_cast<char>(b[pos++]));
        if (pos >= b.size())
            return std::nullopt;
        /**
         * skip name NUL
         */
        ++pos;
        if (type == 0x02) {
            if (pos + 4 > b.size())
                return std::nullopt;
            const std::int32_t len = ReadI32(b, pos);
            pos += 4;
            if (len < 1 || pos + static_cast<std::size_t>(len) > b.size())
                return std::nullopt;
            std::string val(reinterpret_cast<const char*>(b.data() + pos),
                            static_cast<std::size_t>(len - 1));
            pos += static_cast<std::size_t>(len);
            if (name == key)
                return val;
        } else if (type == 0x10) {
            pos += 4;
        } else {
            /**
             * 未使用的元素类型
             */
            return std::nullopt;
        }
    }
    return std::nullopt;
}

} // namespace

fw::CoRpcResp KvSvc::_Reply(std::int32_t status, std::string value) {
    return fw::CoRpcResp::From(std::tuple{status, std::move(value)});
}

fw::CoRpcResp KvSvc::_Missing(const char* name) {
    return fw::CoRpcResp::Error(fw::MakeError(
        fw::ErrorCode::Unavailable,
        std::string("kv: resource '") + name + "' missing"));
}

fw::result<co::Deadline> KvSvc::CtxDeadline() {
    auto ctx = fw::CurrentRequestContext();
    if (!ctx)
        return fw::result<co::Deadline>::err(std::move(ctx.error()));
    return fw::result<co::Deadline>::ok(ctx.value()->deadline);
}

fw::CoRpcResp KvSvc::Get(fw::CoRpcReq req) {
    auto id = req.Parse<std::string>();
    if (!id)
        return fw::CoRpcResp::Error(id.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    auto cache_r = GetComponent<fw::RedisNetResource>("cache");
    auto docs_r = GetComponent<fw::MongoDbResource>("docs");
    if (!cache_r)
        return _Missing("cache");
    if (!docs_r)
        return _Missing("docs");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    const std::string key = "kv:" + id.value();
    auto cache_cli = cache_r.value()->Client();
    if (!cache_cli)
        return fw::CoRpcResp::Error(cache_cli.error());
    auto c = bbt_co_await cache_cli.value()->Get(key, o);
    if (!c)
        return fw::CoRpcResp::Error(c.error());
    if (c.value().has_value())
        /**
         * cache hit
         */
        return _Reply(0, c.value().value());
    s_mongo_reads.fetch_add(1, std::memory_order_acq_rel);
    auto coll = docs_r.value()->DefaultCollection();
    if (!coll)
        return fw::CoRpcResp::Error(coll.error());
    auto f = bbt_co_await coll.value()->FindOne(DocId(id.value()), o);
    if (!f)
        return fw::CoRpcResp::Error(f.error());
    if (!f.value().has_value())
        /**
         * not-found
         */
        return _Reply(1, "");
    auto v = ReadStrField(f.value().value(), "v");
    if (!v)
        return fw::CoRpcResp::Error(fw::MakeError(
            fw::ErrorCode::ProtocolError, "kv: document missing 'v'"));
    /**
     * 写回 cache
     */
    auto w = bbt_co_await cache_cli.value()->Set(key, *v, o);
    if (!w)
        return fw::CoRpcResp::Error(w.error());
    return _Reply(0, *v);
}

fw::CoRpcResp KvSvc::Insert(fw::CoRpcReq req) {
    auto args = req.Parse<std::string, std::string>();
    if (!args)
        return fw::CoRpcResp::Error(args.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    auto docs_r = GetComponent<fw::MongoDbResource>("docs");
    if (!docs_r)
        return _Missing("docs");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    const auto& [id, v] = args.value();
    auto coll = docs_r.value()->DefaultCollection();
    if (!coll)
        return fw::CoRpcResp::Error(coll.error());
    auto r = bbt_co_await coll.value()->InsertOne(DocIdV(id, v), o);
    /**
     * 原样传播
     */
    if (!r)
        return fw::CoRpcResp::Error(r.error());
    if (!r.value().acknowledged)
        return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::OutcomeUnknown, "kv: mongo insert unacknowledged"));
    return _Reply(0, v);
}

/**
 * 更新：先落 Mongo，再失效并刷新 Redis（非强一致 cache 承诺）。
 */
fw::CoRpcResp KvSvc::Update(fw::CoRpcReq req) {
    auto args = req.Parse<std::string, std::string>();
    if (!args)
        return fw::CoRpcResp::Error(args.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    auto cache_r = GetComponent<fw::RedisNetResource>("cache");
    auto docs_r = GetComponent<fw::MongoDbResource>("docs");
    if (!cache_r)
        return _Missing("cache");
    if (!docs_r)
        return _Missing("docs");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    const auto& [id, v] = args.value();
    const std::string key = "kv:" + id;
    auto coll = docs_r.value()->DefaultCollection();
    if (!coll)
        return fw::CoRpcResp::Error(coll.error());
    auto u = bbt_co_await coll.value()->UpdateOne(DocId(id), DocSetV(v), o);
    if (!u)
        return fw::CoRpcResp::Error(u.error());
    if (!u.value().acknowledged || !u.value().matched_count.has_value())
        return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::OutcomeUnknown, "kv: mongo match count unknown"));
    auto cache_cli = cache_r.value()->Client();
    if (!cache_cli)
        return fw::CoRpcResp::Error(cache_cli.error());
    /**
     * 失效
     */
    auto d = bbt_co_await cache_cli.value()->Delete({key}, o);
    if (!d)
        return fw::CoRpcResp::Error(d.error());
    /**
     * 刷新
     */
    auto w = bbt_co_await cache_cli.value()->Set(key, v, o);
    if (!w)
        return fw::CoRpcResp::Error(w.error());
    return _Reply(static_cast<std::int32_t>(*u.value().matched_count), v);
}

fw::CoRpcResp KvSvc::Exists(fw::CoRpcReq req) {
    auto id = req.Parse<std::string>();
    if (!id)
        return fw::CoRpcResp::Error(id.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    auto cache_r = GetComponent<fw::RedisNetResource>("cache");
    if (!cache_r)
        return _Missing("cache");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    auto cache_cli = cache_r.value()->Client();
    if (!cache_cli)
        return fw::CoRpcResp::Error(cache_cli.error());
    auto e = bbt_co_await cache_cli.value()->Exists("kv:" + id.value(), o);
    if (!e)
        return fw::CoRpcResp::Error(e.error());
    return _Reply(e.value() ? 1 : 0, "");
}

fw::CoRpcResp KvSvc::Ping(fw::CoRpcReq req) {
    /**
     * 占位参数，保持位置 codec 一致
     */
    auto id = req.Parse<std::string>();
    if (!id)
        return fw::CoRpcResp::Error(id.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    auto cache_r = GetComponent<fw::RedisNetResource>("cache");
    if (!cache_r)
        return _Missing("cache");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    auto cache_cli = cache_r.value()->Client();
    if (!cache_cli)
        return fw::CoRpcResp::Error(cache_cli.error());
    auto r = bbt_co_await cache_cli.value()->Ping(o);
    if (!r)
        return fw::CoRpcResp::Error(r.error());
    return _Reply(0, "PONG");
}

/**
 * 有限 deadline 探针：把当前请求 deadline 的剩余预算回传。
 */
fw::CoRpcResp KvSvc::ProbeDeadline(fw::CoRpcReq req) {
    /**
     * 占位参数，保持位置 codec 一致
     */
    auto id = req.Parse<std::string>();
    if (!id)
        return fw::CoRpcResp::Error(id.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    const auto d = deadline_r.value();
    if (d == co::Deadline::max())
        return _Reply(-1, "unbounded");
    const auto remain = std::chrono::duration_cast<std::chrono::milliseconds>(
                            d - Clock::now())
                            .count();
    return _Reply(static_cast<std::int32_t>(remain), "");
}

/**
 * 过期请求路径：等父预算真实到期后，用父 deadline 调资源。handler 若把
 * Deadline::max() 下传则此处会成功、键被写入；正确传播则 infra 在发起
 * I/O 前返回 TimedOut，键不出现——两者结果不同，断言可区分。
 */
fw::CoRpcResp KvSvc::ExpiredSet(fw::CoRpcReq req) {
    auto args = req.Parse<std::string, std::string>();
    if (!args)
        return fw::CoRpcResp::Error(args.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    auto cache_r = GetComponent<fw::RedisNetResource>("cache");
    if (!cache_r)
        return _Missing("cache");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    /**
     * 等到父预算真实到期（无 sleep）：CoWaiter 在 deadline 处落定。
     */
    auto waiter = co::sync::CoWaiter::Create();
    co::WaitOptions wo;
    wo.deadline = o.deadline;
    (void)waiter->Wait(wo);
    const auto& [id, v] = args.value();
    /**
     * 期望 TimedOut（无 I/O）
     */
    auto cache_cli = cache_r.value()->Client();
    if (!cache_cli)
        return fw::CoRpcResp::Error(cache_cli.error());
    auto s = bbt_co_await cache_cli.value()->Set("kv:" + id, v, o);
    if (!s)
        return fw::CoRpcResp::Error(s.error());
    return _Reply(0, "SET");
}

/**
 * 关闭中在途：停在宿主注入的闸门上直到放行（真实 HTTP handler 在途）；放行后
 * 在关闭排空期间（资源尚未收束）经 GetComponent 取 Redis/Mongo 执行真实操作，
 * 证明资源本体在排空完成前仍活跃可用。
 */
fw::CoRpcResp KvSvc::Hold(fw::CoRpcReq req) {
    auto id = req.Parse<std::string>();
    if (!id)
        return fw::CoRpcResp::Error(id.error());
    auto deadline_r = CtxDeadline();
    if (!deadline_r)
        return fw::CoRpcResp::Error(deadline_r.error());
    if (!s_hold_gate)
        return fw::CoRpcResp::Error(fw::MakeError(
            fw::ErrorCode::RuntimeUnavailable, "kv: hold gate absent"));
    s_hold_gate();
    /**
     * 放行后（排空期间）：真实 Redis 写-读回环 + Mongo 落库。失败路径原样
     * 回传底层错误（不泛化），并如实向观察者报告 false。
     */
    auto cache_r = GetComponent<fw::RedisNetResource>("cache");
    auto docs_r = GetComponent<fw::MongoDbResource>("docs");
    if (!cache_r)
        return _Missing("cache");
    if (!docs_r)
        return _Missing("docs");
    inf::CallOptions o;
    o.deadline = deadline_r.value();
    const std::string key = "kv:" + id.value();
    auto cache_cli = cache_r.value()->Client();
    if (!cache_cli) {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(cache_cli.error());
    }
    auto s = bbt_co_await cache_cli.value()->Set(key, "held", o);
    if (!s) {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(s.error());
    }
    auto g = bbt_co_await cache_cli.value()->Get(key, o);
    if (!g) {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(g.error());
    }
    if (!g.value().has_value() || *g.value() != "held") {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(fw::MakeError(
            fw::ErrorCode::ProtocolError,
            "kv: hold readback mismatch during shutdown"));
    }
    auto coll = docs_r.value()->DefaultCollection();
    if (!coll) {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(coll.error());
    }
    auto ins = bbt_co_await coll.value()->InsertOne(DocIdV("c3-held-" + id.value(), "held"), o);
    if (!ins) {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(ins.error());
    }
    if (!ins.value().acknowledged) {
        if (s_hold_op_report)
            s_hold_op_report(false);
        return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::OutcomeUnknown, "kv: mongo insert unacknowledged"));
    }
    if (s_hold_op_report)
        s_hold_op_report(true);
    return _Reply(0, "HELD");
}

} // namespace fw8test
