#pragma once

#include <memory>

#include "beams_ipc/callback_group.h"
#include "beams_ipc/participant.h"
#include "beams_ipc/publisher.h"
#include "beams_ipc/service_client.h"
#include "beams_ipc/service_server.h"
#include "beams_ipc/subscription.h"

namespace beams_ipc::detail {

// Friend access struct used by the Fast-DDS bridge layer to construct
// private-constructor public types and reach into private impl_ pointers.
// Defined entirely inline; not part of the installed API surface.
struct LibraryInternal {
    static std::unique_ptr<CallbackGroup> make_callback_group() {
        return std::unique_ptr<CallbackGroup>(new CallbackGroup());
    }

    static std::unique_ptr<Participant> make_participant() {
        return std::unique_ptr<Participant>(new Participant());
    }

    static std::unique_ptr<BasicPublisher> make_basic_publisher() {
        return std::unique_ptr<BasicPublisher>(new BasicPublisher());
    }

    static std::unique_ptr<Subscription> make_subscription() {
        return std::unique_ptr<Subscription>(new Subscription());
    }

    static std::unique_ptr<BasicServiceClient> make_basic_service_client() {
        return std::unique_ptr<BasicServiceClient>(new BasicServiceClient());
    }

    static std::unique_ptr<BasicServiceServer> make_basic_service_server() {
        return std::unique_ptr<BasicServiceServer>(new BasicServiceServer());
    }

    static Participant::Impl*         impl(Participant& p)         noexcept { return p.impl_.get(); }
    static CallbackGroup::Impl*       impl(CallbackGroup& g)       noexcept { return g.impl_.get(); }
    static BasicPublisher::Impl*      impl(BasicPublisher& b)      noexcept { return b.impl_.get(); }
    static Subscription::Impl*        impl(Subscription& s)        noexcept { return s.impl_.get(); }
    static std::shared_ptr<Subscription::Impl>& impl_shared(Subscription& s) noexcept { return s.impl_; }
    static BasicServiceClient::Impl*  impl(BasicServiceClient& c)  noexcept { return c.impl_.get(); }
    static BasicServiceServer::Impl*  impl(BasicServiceServer& s)  noexcept { return s.impl_.get(); }
};

}  // namespace beams_ipc::detail
