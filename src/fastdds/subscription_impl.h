#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include <fastdds/dds/subscriber/DataReader.hpp>
#include <fastdds/dds/subscriber/DataReaderListener.hpp>
#include <fastdds/dds/topic/Topic.hpp>

#include "beams_ipc/callback_group.h"
#include "beams_ipc/subscription.h"

namespace beams_ipc {

class SubscriptionListener;  // fwd

struct Subscription::Impl {
    Impl();
    ~Impl();

    Impl(const Impl&)            = delete;
    Impl& operator=(const Impl&) = delete;

    eprosima::fastdds::dds::DomainParticipant* dds_participant{nullptr};
    eprosima::fastdds::dds::Subscriber*        dds_subscriber{nullptr};
    eprosima::fastdds::dds::Topic*             dds_topic{nullptr};
    eprosima::fastdds::dds::DataReader*        dds_reader{nullptr};

    std::function<void(std::span<const std::byte>)> on_bytes;
    CallbackGroup*                                  group{nullptr};
    std::unique_ptr<SubscriptionListener>           listener;
    std::atomic<bool>                               shutting_down{false};
};

class SubscriptionListener final : public eprosima::fastdds::dds::DataReaderListener {
public:
    explicit SubscriptionListener(std::weak_ptr<Subscription::Impl> owner) noexcept
        : owner_(std::move(owner)) {}

    void on_data_available(eprosima::fastdds::dds::DataReader* reader) override;

private:
    std::weak_ptr<Subscription::Impl> owner_;
};

}  // namespace beams_ipc
