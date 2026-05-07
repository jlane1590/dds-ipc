#include "beams_ipc/error.h"

namespace beams_ipc {

std::string_view error_message(Error e) noexcept {
    switch (e) {
        case Error::Ok:                    return "ok";
        case Error::InvalidArgument:       return "invalid argument";
        case Error::NotInitialized:        return "not initialized";
        case Error::AlreadyExists:         return "already exists";
        case Error::NotFound:              return "not found";
        case Error::Timeout:               return "timeout";
        case Error::SerializationFailed:   return "serialization failed";
        case Error::DeserializationFailed: return "deserialization failed";
        case Error::TransportError:        return "transport error";
        case Error::Shutdown:              return "shutdown";
        case Error::Internal:              return "internal error";
    }
    return "unknown error";
}

}  // namespace beams_ipc
