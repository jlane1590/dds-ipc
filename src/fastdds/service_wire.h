#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "beams_ipc/error.h"

namespace beams_ipc {

// Wire framing shared by client and server.
//
//   Request:  [16-byte UUID][user request bytes...]
//   Reply:    [16-byte UUID][int32 error_code][user reply bytes...]
//
// UUIDs are 16 random bytes; the server echoes the request UUID in the
// reply so the client can match concurrent in-flight calls.

constexpr std::size_t kUuidSize          = 16;
constexpr std::size_t kRequestHeaderSize = kUuidSize;
constexpr std::size_t kReplyHeaderSize   = kUuidSize + sizeof(int32_t);

using Uuid    = std::array<std::byte, kUuidSize>;
using UuidKey = std::string;  // raw 16-byte key for hash maps

inline UuidKey to_key(const Uuid& u) {
    return UuidKey(reinterpret_cast<const char*>(u.data()), u.size());
}

class UuidGenerator {
public:
    UuidGenerator() : engine_(std::random_device{}()) {}

    Uuid next() {
        Uuid out{};
        auto hi = engine_();
        auto lo = engine_();
        std::memcpy(out.data(),                           &hi, sizeof(hi));
        std::memcpy(out.data() + sizeof(hi),              &lo, sizeof(lo));
        return out;
    }

private:
    std::mt19937_64 engine_;
};

// Build a request wire frame. Returns total bytes including header.
inline std::vector<std::byte> encode_request(const Uuid& uuid,
                                             std::span<const std::byte> body) {
    std::vector<std::byte> out(kRequestHeaderSize + body.size());
    std::memcpy(out.data(),                  uuid.data(), kUuidSize);
    if (!body.empty()) {
        std::memcpy(out.data() + kUuidSize,  body.data(), body.size());
    }
    return out;
}

// Decode a request wire frame. On success, fills `uuid` and returns a span
// over the request body inside the input buffer (no copy).
inline bool decode_request(std::span<const std::byte>     wire,
                           Uuid&                          uuid_out,
                           std::span<const std::byte>&    body_out) noexcept {
    if (wire.size() < kRequestHeaderSize) return false;
    std::memcpy(uuid_out.data(), wire.data(), kUuidSize);
    body_out = wire.subspan(kUuidSize);
    return true;
}

inline std::vector<std::byte> encode_reply(const Uuid& uuid,
                                           Error error,
                                           std::span<const std::byte> body) {
    std::vector<std::byte> out(kReplyHeaderSize + body.size());
    std::memcpy(out.data(),                   uuid.data(), kUuidSize);
    int32_t code = static_cast<int32_t>(error);
    std::memcpy(out.data() + kUuidSize,       &code, sizeof(code));
    if (!body.empty()) {
        std::memcpy(out.data() + kReplyHeaderSize, body.data(), body.size());
    }
    return out;
}

inline bool decode_reply(std::span<const std::byte>     wire,
                         Uuid&                          uuid_out,
                         Error&                         error_out,
                         std::span<const std::byte>&    body_out) noexcept {
    if (wire.size() < kReplyHeaderSize) return false;
    std::memcpy(uuid_out.data(), wire.data(), kUuidSize);
    int32_t code = 0;
    std::memcpy(&code, wire.data() + kUuidSize, sizeof(code));
    error_out = static_cast<Error>(code);
    body_out  = wire.subspan(kReplyHeaderSize);
    return true;
}

inline std::string request_type_name(const std::string& user_type_name) {
    return "beams_ipc::Req::" + user_type_name;
}

inline std::string reply_type_name(const std::string& user_type_name) {
    return "beams_ipc::Rep::" + user_type_name;
}

inline std::string request_topic_name(const std::string& service) {
    return service + "/Request";
}

inline std::string reply_topic_name(const std::string& service) {
    return service + "/Reply";
}

}  // namespace beams_ipc
