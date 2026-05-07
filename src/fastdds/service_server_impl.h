#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <vector>

#include <fastdds/dds/publisher/DataWriter.hpp>
#include <fastdds/dds/subscriber/DataReader.hpp>
#include <fastdds/dds/subscriber/DataReaderListener.hpp>
#include <fastdds/dds/topic/Topic.hpp>

#include "beams_ipc/callback_group.h"
#include "beams_ipc/service_server.h"

namespace beams_ipc {

class ServiceServerRequestListener;

struct BasicServiceServer::Impl {
    Impl() = default;
    ~Impl();

    Impl(const Impl&)            = delete;
    Impl& operator=(const Impl&) = delete;

    eprosima::fastdds::dds::DomainParticipant* dds_participant{nullptr};
    eprosima::fastdds::dds::Publisher*         dds_publisher{nullptr};
    eprosima::fastdds::dds::Subscriber*        dds_subscriber{nullptr};
    eprosima::fastdds::dds::Topic*             request_topic{nullptr};
    eprosima::fastdds::dds::Topic*             reply_topic{nullptr};
    eprosima::fastdds::dds::DataReader*        request_reader{nullptr};
    eprosima::fastdds::dds::DataWriter*        reply_writer{nullptr};

    BasicServiceServer::ByteHandler            handler;
    CallbackGroup*                             group{nullptr};
    std::unique_ptr<ServiceServerRequestListener> listener;
    std::atomic<bool>                          shutting_down{false};
};

class ServiceServerRequestListener final : public eprosima::fastdds::dds::DataReaderListener {
public:
    explicit ServiceServerRequestListener(BasicServiceServer::Impl* owner) noexcept
        : owner_(owner) {}
    void on_data_available(eprosima::fastdds::dds::DataReader* reader) override;
private:
    BasicServiceServer::Impl* owner_;
};

}  // namespace beams_ipc
