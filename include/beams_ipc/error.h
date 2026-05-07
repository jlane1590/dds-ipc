#pragma once

#include <string_view>

namespace beams_ipc {

enum class Error {
    Ok = 0,
    InvalidArgument,
    NotInitialized,
    AlreadyExists,
    NotFound,
    Timeout,
    SerializationFailed,
    DeserializationFailed,
    TransportError,
    Shutdown,
    Internal,
};

[[nodiscard]] std::string_view error_message(Error e) noexcept;

[[nodiscard]] inline bool ok(Error e) noexcept { return e == Error::Ok; }

}  // namespace beams_ipc
