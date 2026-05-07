#pragma once

#include <memory>

#include "beams_ipc/error.h"

namespace beams_ipc {

class Participant;
namespace detail { struct LibraryInternal; }

// One CallbackGroup owns one dispatcher thread. All callbacks bound to a group
// run serially in FIFO order on that thread. Two subscriptions in different
// groups can run concurrently. Use a separate group to give a topic isolation
// from other callbacks (e.g. an Abort topic that must not be blocked behind a
// slow status callback).
//
// CallbackGroups are owned by their Participant; the user holds a non-owning
// reference. Their lifetime ends when the Participant is destroyed.
class CallbackGroup {
public:
    ~CallbackGroup();

    CallbackGroup(const CallbackGroup&)            = delete;
    CallbackGroup& operator=(const CallbackGroup&) = delete;
    CallbackGroup(CallbackGroup&&)                 = delete;
    CallbackGroup& operator=(CallbackGroup&&)      = delete;

    // Internal: opaque handle to the bridge implementation. Not part of the
    // stable public API; do not call from user code.
    struct Impl;
    Impl* native_impl() noexcept { return impl_.get(); }

private:
    friend class Participant;
    friend struct detail::LibraryInternal;
    CallbackGroup();
    std::unique_ptr<Impl> impl_;
};

}  // namespace beams_ipc
