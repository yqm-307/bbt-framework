#pragma once

#include <cstdint>
#include <utility>

#include <bbt/infra/mongo/MongoTypes.hpp>

#include <bbt/framework/Result.hpp>

namespace bbt::framework::detail {

inline result<std::uint64_t> DeletedCount(result<bbt::infra::mongo::WriteResult> write) {
    if (!write)
        return result<std::uint64_t>::err(std::move(write.error()));
    if (!write.value().acknowledged || !write.value().deleted_count.has_value())
        return result<std::uint64_t>::err(MakeError(ErrorCode::OutcomeUnknown, "mongo delete count unknown"));
    return result<std::uint64_t>::ok(*write.value().deleted_count);
}

}
