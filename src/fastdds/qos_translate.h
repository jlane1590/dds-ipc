#pragma once

#include <fastdds/dds/publisher/qos/DataWriterQos.hpp>
#include <fastdds/dds/subscriber/qos/DataReaderQos.hpp>

#include "beams_ipc/qos.h"

namespace beams_ipc {

eprosima::fastdds::dds::DataWriterQos to_dds_qos(const PublisherQos& q);
eprosima::fastdds::dds::DataReaderQos to_dds_qos(const SubscriptionQos& q);

}  // namespace beams_ipc
