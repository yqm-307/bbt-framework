#pragma once

#include <bbt/framework/internal/Registry.hpp>

namespace bbt::framework::detail {

template <class T>
T* Registry::NewManaged(ConstructKey k) {
    return new T(k);
}

template <class T, class Opt>
T* Registry::NewManaged(ConstructKey k, Opt&& options) {
    return new T(k, std::forward<Opt>(options));
}

template <class T>
void Registry::DeleteManaged(T* p) noexcept {
    delete p;
}

}
