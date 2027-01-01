#pragma once
/**
 * @brief 服务共用的生命周期回调和出站 RPC 接口。业务从 CoService 派生。
 */

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <typeinfo>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/framework/CallOptions.hpp>
#include <bbt/framework/CoRpc.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/Route.hpp>
#include <bbt/framework/ServiceCaller.hpp>
#include <bbt/framework/internal/ObjectBase.hpp>

namespace bbt::infra::http {
class Router;
}

namespace bbt::framework {

/**
 * @brief Service 的类型擦除基类。
 *
 * @par 职责
 * 提供服务身份观察面、业务生命周期 hook 的默认实现、组件能力集合的运行时
 * 判定。OnInstall 和 OnUninstall 在发起操作的协程中同步执行；其他生命周期回调
 * 在受管协程中执行，等待超时不会取消正在执行的回调，框架保留对象直到回调结束。
 * 默认虚生命周期 hook 继承自 ObjectBase。
 *
 * @par 不负责
 * 不提供模板化的 GetComponent；类型化访问由 CoService<Components...> 负责。
 *
 * @par 约束
 * 业务通过 CoService<Components...> 派生使用，不得直接构造或销毁
 * CoServiceBase 派生对象。
 */
class CoServiceBase : public ObjectBase {
public:
    /**
     * @brief 返回本服务的非拥有对象句柄。
     */
    ObjectHandle Handle() const { return _ObjectHandle(); }
    /**
     * @brief 返回本服务当前身份与状态的值快照。
     */
    ObjectInfo Info() const;

    /**
     * @brief 发放可显式传给组件的出站能力；能力随该服务的接线状态生效。
     */
    ServiceCaller CreateServiceCaller() const { return ServiceCaller{Handle()}; }

protected:
    using ObjectBase::SpawnTask;

    /**
     * @brief 受控构造，只接受 Registry 发放的 ConstructKey。
     */
    explicit CoServiceBase(detail::ConstructKey) {}
    bbt_co_domain_only ~CoServiceBase() noexcept override = default;

    /**
     * @brief 按服务名和方法名发送请求，等待回复。custom 只传路由字段。
     * 在受管协程内使用 bbt_co_await；缺少父请求预算时须显式提供有限期限。
     *
     * @return 服务没有发送通道时返回 RuntimeUnavailable；域外调用返回 InvalidContext。
     * 期限、路由、发送和回复错误按实际原因返回。
     */
    bbt_co_async result<CoRpcResp> call(
        std::string_view service_name,
        std::string_view method_name,
        const CoRpcReq& request,
        const RouteFields& custom = {},
        const CallOptions& options = {});

    /**
     * @brief 发送 protobuf 请求并将回复解码为 Resp。
     * Req 和 Resp 都须提供 ProtoCodec；类型名取自各自的 protobuf descriptor。
     * 和接受 CoRpcReq 的重载一样，在受管请求的协程中用 bbt_co_await 调用。
     */
    template <class Req, class Resp>
    bbt_co_async result<Resp> call(
        std::string_view service_name,
        std::string_view method_name,
        const Req& request,
        const RouteFields& custom = {},
        const CallOptions& options = {});

    /**
     * @brief 在安装期注册本服务的 HTTP 路由（仅调用一次，绑定已就绪且锁外执行）。
     *
     * 路由随后冻结；Start 期统一预合成并校验全局冲突。非空路由要求 AppOptions::ListenHttp
     * 已配置，且当前服务执行策略不得为 SerialByKey。抛出的异常映射为 InternalError。
     */
    virtual void OnConfigureHttp(bbt::infra::http::Router& router) {
        (void)router;
        m_default_http_config = true;
    }

    /**
     * @brief 判定类型是否属于派生模板声明的组件能力集合。
     *
     * 由 CoService<Components...> 展开 typeid 列表实现。
     *
     * @param t 待判定的组件类型。
     * @return 类型在声明集合内时返回 true。
     */
    virtual bool _AllowsComponent(const std::type_info& t) const noexcept = 0;

private:
    void _BindNetwork(const std::shared_ptr<AppRuntimeState>& runtime) { m_egress = runtime; }

    /* Registry 锁内读写；单次调用取强引用后释放锁。 */
    std::weak_ptr<AppRuntimeState> m_egress;
    bool m_default_http_config = false;

    friend class detail::Registry;
    friend class CoApp;
    friend class ServiceCaller;
};

}

#include <bbt/framework/internal/__TServiceBase.hpp>
