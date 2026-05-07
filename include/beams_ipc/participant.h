#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "beams_ipc/callback_group.h"
#include "beams_ipc/error.h"
#include "beams_ipc/publisher.h"
#include "beams_ipc/qos.h"
#include "beams_ipc/serializer.h"
#include "beams_ipc/service_client.h"
#include "beams_ipc/service_server.h"
#include "beams_ipc/subscription.h"

namespace beams_ipc {

namespace detail { struct LibraryInternal; }

// How the participant talks to its peers.
//
//   SharedMemory  - SHM only. Lowest latency, highest throughput. Leaves
//                   files in /dev/shm; if a process is SIGKILLed those files
//                   leak and can block subsequent participants in the same
//                   domain. Use systemd + tmpfiles.d cleanup in production.
//
//   UdpLocalhost  - UDP bound to the loopback interface only. No /dev/shm
//                   state, so ungraceful exits leave nothing to clean up.
//                   Same-host only (does not reach peers on the network).
//                   Slower than SHM but typically <1 ms on loopback.
//
//   Network       - SHM (for same-host peers) + UDP on all interfaces (for
//                   peers on the network). Inherits SHM's cleanup caveat.
enum class Transport {
    SharedMemory,
    UdpLocalhost,
    Network,
};

struct ParticipantConfig {
    std::uint32_t domain_id        = 0;
    Transport     transport        = Transport::SharedMemory;
    std::string   participant_name = "beams_ipc";
};

class Participant {
public:
    [[nodiscard]] static Error create(const ParticipantConfig& cfg,
                                      std::unique_ptr<Participant>& out);

    ~Participant();

    Participant(const Participant&)            = delete;
    Participant& operator=(const Participant&) = delete;
    Participant(Participant&&)                 = delete;
    Participant& operator=(Participant&&)      = delete;

    // Default callback group: one dispatcher thread shared by every
    // subscription / service handler created on this participant unless they
    // explicitly bind to another group.
    CallbackGroup& default_group() noexcept;

    // Create a new callback group. Ownership stays with the participant; the
    // returned non-owning pointer is valid until the participant is destroyed.
    Error create_callback_group(CallbackGroup*& out);

    // Create a typed publisher.
    template <Serializable T>
    [[nodiscard]] Error create_publisher(std::string_view topic,
                                         const PublisherQos& qos,
                                         std::unique_ptr<Publisher<T>>& out) {
        std::unique_ptr<BasicPublisher> base;
        Error e = create_basic_publisher(topic, std::string(Serializer<T>::type_name()),
                                         qos, base);
        if (e != Error::Ok) return e;
        out = std::make_unique<Publisher<T>>(std::move(base));
        return Error::Ok;
    }

    // Create a typed subscription. `on_message` runs on `group`'s dispatcher
    // thread, FIFO-serial with everything else bound to that group. The
    // subscription stays active until the returned handle is destroyed.
    template <Serializable T, class Fn>
    [[nodiscard]] Error create_subscription(std::string_view topic,
                                            const SubscriptionQos& qos,
                                            CallbackGroup& group,
                                            Fn&& on_message,
                                            std::unique_ptr<Subscription>& out) {
        std::function<void(std::span<const std::byte>)> byte_cb =
            [cb = std::forward<Fn>(on_message)]
            (std::span<const std::byte> bytes) mutable {
                T value{};
                if (Serializer<T>::deserialize(bytes, value) == Error::Ok) {
                    cb(value);
                }
            };
        return create_basic_subscription(topic, std::string(Serializer<T>::type_name()),
                                         qos, group, std::move(byte_cb), out);
    }

    // Create a typed service client. The reply callback (for call_async) will
    // run on `group`; sync `call()` blocks the caller until reply or timeout.
    template <Serializable Req, Serializable Rep>
    [[nodiscard]] Error create_client(std::string_view service,
                                      const ServiceQos& qos,
                                      CallbackGroup& group,
                                      std::unique_ptr<ServiceClient<Req, Rep>>& out) {
        std::unique_ptr<BasicServiceClient> base;
        Error e = create_basic_service_client(
            service,
            std::string(Serializer<Req>::type_name()),
            std::string(Serializer<Rep>::type_name()),
            qos, group, base);
        if (e != Error::Ok) return e;
        out = std::make_unique<ServiceClient<Req, Rep>>(std::move(base));
        return Error::Ok;
    }

    // Create a typed service server. `handler` runs on `group`'s dispatcher
    // thread, FIFO-serial with everything else bound to that group.
    template <Serializable Req, Serializable Rep, class Fn>
    [[nodiscard]] Error create_server(std::string_view service,
                                      const ServiceQos& qos,
                                      CallbackGroup& group,
                                      Fn&& handler,
                                      std::unique_ptr<ServiceServer<Req, Rep>>& out) {
        BasicServiceServer::ByteHandler byte_handler =
            [h = std::forward<Fn>(handler)]
            (std::span<const std::byte> req_bytes, std::vector<std::byte>& rep_bytes) mutable {
                Req req{};
                if (Serializer<Req>::deserialize(req_bytes, req) != Error::Ok) {
                    return Error::DeserializationFailed;
                }
                Rep rep{};
                Error e = h(req, rep);
                if (e != Error::Ok) return e;
                return Serializer<Rep>::serialize(rep, rep_bytes);
            };
        std::unique_ptr<BasicServiceServer> base;
        Error e = create_basic_service_server(
            service,
            std::string(Serializer<Req>::type_name()),
            std::string(Serializer<Rep>::type_name()),
            qos, group, std::move(byte_handler), base);
        if (e != Error::Ok) return e;
        out = std::make_unique<ServiceServer<Req, Rep>>(std::move(base));
        return Error::Ok;
    }

    // Internal: opaque handle to the bridge implementation.
    struct Impl;
    Impl* native_impl() noexcept { return impl_.get(); }

private:
    friend struct detail::LibraryInternal;
    Participant();

    Error create_basic_publisher(std::string_view topic,
                                 std::string type_name,
                                 const PublisherQos& qos,
                                 std::unique_ptr<BasicPublisher>& out);

    Error create_basic_subscription(std::string_view topic,
                                    std::string type_name,
                                    const SubscriptionQos& qos,
                                    CallbackGroup& group,
                                    std::function<void(std::span<const std::byte>)> on_bytes,
                                    std::unique_ptr<Subscription>& out);

    Error create_basic_service_client(std::string_view service,
                                      std::string req_type_name,
                                      std::string rep_type_name,
                                      const ServiceQos& qos,
                                      CallbackGroup& group,
                                      std::unique_ptr<BasicServiceClient>& out);

    Error create_basic_service_server(std::string_view service,
                                      std::string req_type_name,
                                      std::string rep_type_name,
                                      const ServiceQos& qos,
                                      CallbackGroup& group,
                                      BasicServiceServer::ByteHandler handler,
                                      std::unique_ptr<BasicServiceServer>& out);

    std::unique_ptr<Impl> impl_;
};

}  // namespace beams_ipc
