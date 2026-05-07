#pragma once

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

// Type-erased service server. The handler receives request bytes, fills
// reply bytes, and returns an Error code that propagates back to the client.
class BasicServiceServer {
public:
    ~BasicServiceServer();

    BasicServiceServer(const BasicServiceServer&)            = delete;
    BasicServiceServer& operator=(const BasicServiceServer&) = delete;

    using ByteHandler = std::function<Error(std::span<const std::byte>,
                                            std::vector<std::byte>&)>;

    struct Impl;
    Impl* native_impl() noexcept { return impl_.get(); }

private:
    friend struct detail::LibraryInternal;
    BasicServiceServer();
    std::unique_ptr<Impl> impl_;
};

// Typed service server. The handler runs on the server's CallbackGroup,
// FIFO-serial with everything else bound to that group.
template <Serializable Req, Serializable Rep>
class ServiceServer {
public:
    using Handler = std::function<Error(const Req&, Rep&)>;

    explicit ServiceServer(std::unique_ptr<BasicServiceServer> base)
        : base_(std::move(base)) {}

    ServiceServer(const ServiceServer&)            = delete;
    ServiceServer& operator=(const ServiceServer&) = delete;

private:
    std::unique_ptr<BasicServiceServer> base_;
};

}  // namespace beams_ipc
