#pragma once

#include <bbt/framework/RpcMethods.hpp>

namespace bbt::framework {

template <auto Ptr>
constexpr detail::MethodDecl<Ptr> Method(const char* name) {
    return detail::MethodDecl<Ptr>{name};
}

template <auto Ptr, class Key, std::size_t Index>
constexpr detail::PositionalKeyedMethodDecl<Ptr, Key, Index>
KeyedMethodAt(const char* name) {
    return detail::PositionalKeyedMethodDecl<Ptr, Key, Index>{name};
}

template <auto Ptr, class Req, class Resp>
constexpr detail::ProtoMethodDecl<Ptr, Req, Resp>
ProtoMethod(const char* name) {
    return detail::ProtoMethodDecl<Ptr, Req, Resp>{name};
}

template <auto Ptr>
constexpr detail::RoleMethodDecl<Ptr> RoleMethod(const char* role, const char* method_name) {
    return {role, method_name};
}

template <auto Ptr, class Req, class Resp>
constexpr detail::RoleMethodDecl<Ptr, Req, Resp> RoleProtoMethod(const char* role, const char* method_name) {
    return {role, method_name};
}

template <class... D>
constexpr detail::MethodList<D...> RpcMethods(D... decls) {
    return detail::MethodList<D...>{std::tuple<D...>(decls...)};
}

}
