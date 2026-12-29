/**
 * @brief 逻辑服务地址和消息值。
 */
#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/framework/Result.hpp>

namespace bbt::framework {

/**
 * @brief 拥有消息的原始字节。按类型编解码请使用 CoRpcReq 或 CoRpcResp。
 */
class Payload {
public:
    Payload() = default;

    /**
     * @brief 以字节向量构造（移动语义）。
     */
    explicit Payload(std::vector<std::uint8_t> bytes)
        : m_bytes(std::move(bytes)) {}

    /**
     * @brief 以字符串内容构造（拷贝为字节）。
     */
    explicit Payload(std::string_view sv)
        : m_bytes(sv.begin(), sv.end()) {}

    /**
     * @brief 载荷字节。
     */
    const std::vector<std::uint8_t>& Bytes() const noexcept { return m_bytes; }

    /**
     * @brief 载荷字节数。
     */
    std::size_t Size() const noexcept { return m_bytes.size(); }

    /**
     * @brief 载荷是否为空。
     */
    bool Empty() const noexcept { return m_bytes.empty(); }

private:
    std::vector<std::uint8_t> m_bytes;
};

/**
 * @brief 可复制的服务逻辑地址，不持有实例、不保证路由可达。
 */
class AppObjectAddress {
public:
    /**
     * @brief 构造服务地址。
     * @param name 服务逻辑名（Validate 要求非空）。
     * @param app 可选的目标 App 逻辑标识；不决定调用方式。
     */
    static AppObjectAddress Service(std::string name, std::string app = {}) {
        AppObjectAddress a;
        a.m_service_name = std::move(name);
        a.m_app = std::move(app);
        return a;
    }

    /**
     * @brief 服务逻辑名。
     */
    const std::string& ServiceName() const noexcept { return m_service_name; }

    /**
     * @brief 目标 App 逻辑标识；空表示未指定。
     */
    const std::string& App() const noexcept { return m_app; }

    /**
     * @brief 检查服务名是否非空，不检查目标是否可达。
     * @return 服务名为空返回 InvalidArgument，否则返回 ok。
     */
    result<void> Validate() const;

private:
    std::string m_service_name;
    std::string m_app;
};

/**
 * @brief 消息流量类别。
 */
enum class AppTrafficClass : std::uint8_t {
    /**
     * infra 生成的控制帧。
     */
    System = 0,

    /**
     * Service 请求流量。
     */
    Service = 1
};

/**
 * @brief 回复要求（None 无回复，Required 要求回复）。
 */
enum class ReplyMode : std::uint8_t {
    None = 0,
    Required = 1
};

/**
 * @brief 应用层消息值（owning）。
 */
struct AppMessage {
    AppObjectAddress source;
    AppObjectAddress target;
    std::string method;
    std::string request_id;
    std::string message_id;
    ReplyMode reply = ReplyMode::None;
    std::uint64_t sequence = 0;
    Payload payload;
};

}
