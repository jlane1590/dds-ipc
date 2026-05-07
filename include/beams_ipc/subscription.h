#pragma once

#include <memory>
#include <utility>

namespace beams_ipc {

namespace detail { struct LibraryInternal; }

// Opaque handle to a live subscription. While this object exists, incoming
// messages are deserialized and dispatched to the user callback on the
// subscription's CallbackGroup. Destroying it cancels the subscription.
class Subscription {
public:
    ~Subscription();

    Subscription(const Subscription&)            = delete;
    Subscription& operator=(const Subscription&) = delete;

    // Internal: opaque handle to the bridge implementation.
    struct Impl;
    Impl* native_impl() noexcept { return impl_.get(); }

private:
    friend struct detail::LibraryInternal;
    Subscription();
    // shared_ptr (not unique_ptr) so listener-posted closures can hold a
    // weak_ptr and safely no-op if the Subscription is destroyed before the
    // dispatcher drains its queue.
    std::shared_ptr<Impl> impl_;
};

}  // namespace beams_ipc
