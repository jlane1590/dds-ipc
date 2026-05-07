#pragma once

#include <fastdds/dds/publisher/DataWriter.hpp>
#include <fastdds/dds/topic/Topic.hpp>

#include "dds_ipc/publisher.h"

namespace dds_ipc {

struct BasicPublisher::Impl {
    Impl() = default;
    ~Impl();

    Impl(const Impl&)            = delete;
    Impl& operator=(const Impl&) = delete;

    eprosima::fastdds::dds::DomainParticipant* dds_participant{nullptr};
    eprosima::fastdds::dds::Publisher*         dds_publisher{nullptr};
    eprosima::fastdds::dds::Topic*             dds_topic{nullptr};
    eprosima::fastdds::dds::DataWriter*        dds_writer{nullptr};
};

}  // namespace dds_ipc
