#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "beams_ipc/error.h"
#include "beams_ipc/serializer.h"

namespace beams_ipc {

namespace detail { struct LibraryInternal; }

// Type-erased service client. Sends opaque request bytes, receives opaque
// reply bytes. The DDS implementation is hidden behind the Impl pointer.
class BasicServiceClient {
public:
    ~BasicServiceClient();

    BasicServiceClient(const BasicServiceClient&)            = delete;
    BasicServiceClient& operator=(const BasicServiceClient&) = delete;

    using ReplyCallback = std::function<void(Error, std::span<const std::byte>)>;

    // Synchronous: blocks up to `timeout` waiting for a reply. On success the
    // reply payload (without the UUID/error header) is copied into `reply_out`.
    Error call_sync(std::span<const std::byte>      request_bytes,
                    std::chrono::milliseconds       timeout,
                    std::vector<std::byte>&         reply_out);

    // Asynchronous: returns immediately. `on_reply` is dispatched on this
    // client's CallbackGroup with either Error::Ok and the reply bytes, or a
    // non-Ok error and an empty span (Timeout, TransportError, or whatever
    // error code the server returned).
    Error call_async(std::span<const std::byte>     request_bytes,
                     std::chrono::milliseconds      timeout,
                     ReplyCallback                  on_reply);

    struct Impl;
    Impl* native_impl() noexcept { return impl_.get(); }

private:
    friend struct detail::LibraryInternal;
    BasicServiceClient();
    std::unique_ptr<Impl> impl_;
};

// Typed service client wrapper.
template <Serializable Req, Serializable Rep>
class ServiceClient {
public:
    using ReplyHandler = std::function<void(Error, const Rep*)>;

    explicit ServiceClient(std::unique_ptr<BasicServiceClient> base)
        : base_(std::move(base)) {}

    ServiceClient(const ServiceClient&)            = delete;
    ServiceClient& operator=(const ServiceClient&) = delete;

    Error call(const Req& request, std::chrono::milliseconds timeout, Rep& reply) {
        std::vector<std::byte> req_bytes;
        if (auto e = Serializer<Req>::serialize(request, req_bytes); e != Error::Ok) return e;

        std::vector<std::byte> rep_bytes;
        if (auto e = base_->call_sync(req_bytes, timeout, rep_bytes); e != Error::Ok) return e;

        return Serializer<Rep>::deserialize(rep_bytes, reply);
    }

    Error call_async(const Req& request, std::chrono::milliseconds timeout,
                     ReplyHandler on_reply) {
        std::vector<std::byte> req_bytes;
        if (auto e = Serializer<Req>::serialize(request, req_bytes); e != Error::Ok) return e;

        auto byte_handler = [h = std::move(on_reply)]
                            (Error err, std::span<const std::byte> bytes) {
            if (err != Error::Ok) {
                h(err, nullptr);
                return;
            }
            Rep rep{};
            if (Serializer<Rep>::deserialize(bytes, rep) == Error::Ok) {
                h(Error::Ok, &rep);
            } else {
                h(Error::DeserializationFailed, nullptr);
            }
        };
        return base_->call_async(req_bytes, timeout, std::move(byte_handler));
    }

private:
    std::unique_ptr<BasicServiceClient> base_;
};

}  // namespace beams_ipc
