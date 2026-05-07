#include "src/fastdds/participant_impl.h"

#include <memory>
#include <string>
#include <utility>

#include <fastdds/dds/domain/DomainParticipantFactory.hpp>
#include <fastdds/dds/domain/qos/DomainParticipantQos.hpp>
#include <fastdds/dds/publisher/qos/PublisherQos.hpp>
#include <fastdds/dds/subscriber/qos/SubscriberQos.hpp>
#include <fastdds/dds/topic/qos/TopicQos.hpp>
#include <fastdds/rtps/common/Locator.hpp>
#include <fastdds/rtps/transport/UDPv4TransportDescriptor.hpp>
#include <fastdds/rtps/transport/shared_mem/SharedMemTransportDescriptor.hpp>
#include <fastdds/utils/IPLocator.hpp>

#include "src/fastdds/library_internal.h"
#include "src/fastdds/opaque_topic_type.h"
#include "src/fastdds/publisher_impl.h"
#include "src/fastdds/qos_translate.h"
#include "src/fastdds/service_client_impl.h"
#include "src/fastdds/service_server_impl.h"
#include "src/fastdds/service_wire.h"
#include "src/fastdds/subscription_impl.h"

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;
namespace rtps = eprosima::fastdds::rtps;

// ---- Participant::Impl -----------------------------------------------------

Participant::Impl::Impl() = default;

Participant::Impl::~Impl() {
    {
        std::lock_guard lock(groups_mu_);
        groups_.clear();
        default_group_ = nullptr;
    }

    {
        std::lock_guard lock(registry_mu_);
        if (dds_participant_) {
            for (auto& [_, topic] : topics_) {
                if (topic) dds_participant_->delete_topic(topic);
            }
        }
        topics_.clear();
        types_.clear();
    }

    if (dds_participant_) {
        if (dds_publisher_)  dds_participant_->delete_publisher(dds_publisher_);
        if (dds_subscriber_) dds_participant_->delete_subscriber(dds_subscriber_);
        dds_participant_->delete_contained_entities();
        dds::DomainParticipantFactory::get_instance()->delete_participant(dds_participant_);
        dds_participant_ = nullptr;
        dds_publisher_   = nullptr;
        dds_subscriber_  = nullptr;
    }
}

Error Participant::Impl::create(const ParticipantConfig& cfg, std::unique_ptr<Impl>& out) {
    auto impl = std::make_unique<Impl>();

    dds::DomainParticipantQos qos;
    qos.name(cfg.participant_name);

    qos.transport().use_builtin_transports = false;

    switch (cfg.transport) {
        case Transport::SharedMemory: {
            auto shm = std::make_shared<rtps::SharedMemTransportDescriptor>();
            qos.transport().user_transports.push_back(shm);
            break;
        }
        case Transport::UdpLocalhost: {
            auto udp = std::make_shared<rtps::UDPv4TransportDescriptor>();
            udp->interfaceWhiteList.emplace_back("127.0.0.1");
            qos.transport().user_transports.push_back(udp);

            // Some kernels do not multicast on the loopback interface by
            // default; add a unicast initial peer at 127.0.0.1 so PDP can
            // also reach localhost peers via unicast. Port 0 lets Fast-DDS
            // sweep the standard discovery port range for this domain.
            rtps::Locator_t peer;
            rtps::IPLocator::setIPv4(peer, "127.0.0.1");
            peer.port = 0;
            qos.wire_protocol().builtin.initialPeersList.push_back(peer);
            break;
        }
        case Transport::Network: {
            auto shm = std::make_shared<rtps::SharedMemTransportDescriptor>();
            qos.transport().user_transports.push_back(shm);
            auto udp = std::make_shared<rtps::UDPv4TransportDescriptor>();
            qos.transport().user_transports.push_back(udp);
            break;
        }
    }

    auto* p = dds::DomainParticipantFactory::get_instance()->create_participant(
        static_cast<int32_t>(cfg.domain_id), qos);
    if (!p) return Error::TransportError;
    impl->dds_participant_ = p;

    impl->dds_publisher_ = p->create_publisher(dds::PUBLISHER_QOS_DEFAULT);
    impl->dds_subscriber_ = p->create_subscriber(dds::SUBSCRIBER_QOS_DEFAULT);
    if (!impl->dds_publisher_ || !impl->dds_subscriber_) return Error::TransportError;

    auto group = detail::LibraryInternal::make_callback_group();
    impl->default_group_ = group.get();
    impl->groups_.push_back(std::move(group));

    out = std::move(impl);
    return Error::Ok;
}

Error Participant::Impl::create_callback_group(CallbackGroup*& out) {
    auto group = detail::LibraryInternal::make_callback_group();
    CallbackGroup* raw = group.get();
    {
        std::lock_guard lock(groups_mu_);
        groups_.push_back(std::move(group));
    }
    out = raw;
    return Error::Ok;
}

Error Participant::Impl::register_type_locked(const std::string& type_name) {
    auto it = types_.find(type_name);
    if (it != types_.end()) return Error::Ok;

    dds::TypeSupport ts(new OpaquePayloadType(type_name));
    auto rc = dds_participant_->register_type(ts, type_name);
    if (rc != dds::RETCODE_OK) return Error::TransportError;
    types_.emplace(type_name, std::move(ts));
    return Error::Ok;
}

Error Participant::Impl::get_or_create_topic(const std::string& topic_name,
                                             const std::string& type_name,
                                             dds::Topic*& out_topic) {
    std::lock_guard lock(registry_mu_);
    if (auto e = register_type_locked(type_name); e != Error::Ok) return e;

    auto it = topics_.find(topic_name);
    if (it != topics_.end()) {
        out_topic = it->second;
        return Error::Ok;
    }

    auto* topic = dds_participant_->create_topic(topic_name, type_name, dds::TOPIC_QOS_DEFAULT);
    if (!topic) return Error::TransportError;
    topics_.emplace(topic_name, topic);
    out_topic = topic;
    return Error::Ok;
}

// ---- Public Participant wrappers -------------------------------------------

Participant::Participant() : impl_(std::make_unique<Impl>()) {}
Participant::~Participant() = default;

Error Participant::create(const ParticipantConfig& cfg, std::unique_ptr<Participant>& out) {
    auto p = detail::LibraryInternal::make_participant();
    Error e = Impl::create(cfg, p->impl_);
    if (e != Error::Ok) return e;
    out = std::move(p);
    return Error::Ok;
}

CallbackGroup& Participant::default_group() noexcept {
    return impl_->default_group();
}

Error Participant::create_callback_group(CallbackGroup*& out) {
    return impl_->create_callback_group(out);
}

Error Participant::create_basic_publisher(std::string_view topic_name,
                                          std::string type_name,
                                          const PublisherQos& qos,
                                          std::unique_ptr<BasicPublisher>& out) {
    dds::Topic* topic = nullptr;
    if (auto e = impl_->get_or_create_topic(std::string(topic_name), type_name, topic);
        e != Error::Ok) {
        return e;
    }

    auto bp = detail::LibraryInternal::make_basic_publisher();
    auto* bi = bp->native_impl();
    bi->dds_participant = impl_->dds_participant();
    bi->dds_publisher   = impl_->dds_publisher();
    bi->dds_topic       = topic;

    auto writer_qos = to_dds_qos(qos);
    bi->dds_writer = bi->dds_publisher->create_datawriter(topic, writer_qos);
    if (!bi->dds_writer) return Error::TransportError;

    out = std::move(bp);
    return Error::Ok;
}

Error Participant::create_basic_subscription(
    std::string_view topic_name,
    std::string type_name,
    const SubscriptionQos& qos,
    CallbackGroup& group,
    std::function<void(std::span<const std::byte>)> on_bytes,
    std::unique_ptr<Subscription>& out) {

    dds::Topic* topic = nullptr;
    if (auto e = impl_->get_or_create_topic(std::string(topic_name), type_name, topic);
        e != Error::Ok) {
        return e;
    }

    auto sub = detail::LibraryInternal::make_subscription();
    auto& si_shared = detail::LibraryInternal::impl_shared(*sub);
    auto* si = si_shared.get();
    si->dds_participant = impl_->dds_participant();
    si->dds_subscriber  = impl_->dds_subscriber();
    si->dds_topic       = topic;
    si->on_bytes        = std::move(on_bytes);
    si->group           = &group;
    si->listener        = std::make_unique<SubscriptionListener>(
        std::weak_ptr<Subscription::Impl>(si_shared));

    auto reader_qos = to_dds_qos(qos);
    si->dds_reader = si->dds_subscriber->create_datareader(
        topic, reader_qos, si->listener.get());
    if (!si->dds_reader) return Error::TransportError;

    out = std::move(sub);
    return Error::Ok;
}

namespace {

PublisherQos service_to_pub_qos(const ServiceQos& q) {
    PublisherQos out;
    out.reliability   = q.reliability;
    out.durability    = Durability::Volatile;
    out.history_depth = q.history_depth;
    return out;
}

SubscriptionQos service_to_sub_qos(const ServiceQos& q) {
    SubscriptionQos out;
    out.reliability   = q.reliability;
    out.durability    = Durability::Volatile;
    out.history_depth = q.history_depth;
    return out;
}

}  // namespace

Error Participant::create_basic_service_client(std::string_view service,
                                               std::string req_type_name,
                                               std::string rep_type_name,
                                               const ServiceQos& qos,
                                               CallbackGroup& group,
                                               std::unique_ptr<BasicServiceClient>& out) {
    const std::string svc(service);
    dds::Topic* req_topic = nullptr;
    dds::Topic* rep_topic = nullptr;
    if (auto e = impl_->get_or_create_topic(request_topic_name(svc),
                                            request_type_name(req_type_name),
                                            req_topic);
        e != Error::Ok) return e;
    if (auto e = impl_->get_or_create_topic(reply_topic_name(svc),
                                            reply_type_name(rep_type_name),
                                            rep_topic);
        e != Error::Ok) return e;

    auto client = detail::LibraryInternal::make_basic_service_client();
    auto* ci = client->native_impl();
    ci->dds_participant = impl_->dds_participant();
    ci->dds_publisher   = impl_->dds_publisher();
    ci->dds_subscriber  = impl_->dds_subscriber();
    ci->request_topic   = req_topic;
    ci->reply_topic     = rep_topic;
    ci->group           = &group;

    auto writer_qos = to_dds_qos(service_to_pub_qos(qos));
    ci->request_writer = ci->dds_publisher->create_datawriter(req_topic, writer_qos);
    if (!ci->request_writer) return Error::TransportError;

    ci->listener = std::make_unique<ServiceClientReplyListener>(ci);
    auto reader_qos = to_dds_qos(service_to_sub_qos(qos));
    ci->reply_reader = ci->dds_subscriber->create_datareader(
        rep_topic, reader_qos, ci->listener.get());
    if (!ci->reply_reader) return Error::TransportError;

    out = std::move(client);
    return Error::Ok;
}

Error Participant::create_basic_service_server(std::string_view service,
                                               std::string req_type_name,
                                               std::string rep_type_name,
                                               const ServiceQos& qos,
                                               CallbackGroup& group,
                                               BasicServiceServer::ByteHandler handler,
                                               std::unique_ptr<BasicServiceServer>& out) {
    const std::string svc(service);
    dds::Topic* req_topic = nullptr;
    dds::Topic* rep_topic = nullptr;
    if (auto e = impl_->get_or_create_topic(request_topic_name(svc),
                                            request_type_name(req_type_name),
                                            req_topic);
        e != Error::Ok) return e;
    if (auto e = impl_->get_or_create_topic(reply_topic_name(svc),
                                            reply_type_name(rep_type_name),
                                            rep_topic);
        e != Error::Ok) return e;

    auto server = detail::LibraryInternal::make_basic_service_server();
    auto* si = server->native_impl();
    si->dds_participant = impl_->dds_participant();
    si->dds_publisher   = impl_->dds_publisher();
    si->dds_subscriber  = impl_->dds_subscriber();
    si->request_topic   = req_topic;
    si->reply_topic     = rep_topic;
    si->handler         = std::move(handler);
    si->group           = &group;

    auto writer_qos = to_dds_qos(service_to_pub_qos(qos));
    si->reply_writer = si->dds_publisher->create_datawriter(rep_topic, writer_qos);
    if (!si->reply_writer) return Error::TransportError;

    si->listener = std::make_unique<ServiceServerRequestListener>(si);
    auto reader_qos = to_dds_qos(service_to_sub_qos(qos));
    si->request_reader = si->dds_subscriber->create_datareader(
        req_topic, reader_qos, si->listener.get());
    if (!si->request_reader) return Error::TransportError;

    out = std::move(server);
    return Error::Ok;
}

}  // namespace beams_ipc
