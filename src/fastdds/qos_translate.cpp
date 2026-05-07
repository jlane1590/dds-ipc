#include "src/fastdds/qos_translate.h"

#include <cstdint>

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;

namespace {

dds::ReliabilityQosPolicyKind translate(Reliability r) noexcept {
    switch (r) {
        case Reliability::BestEffort: return dds::BEST_EFFORT_RELIABILITY_QOS;
        case Reliability::Reliable:   return dds::RELIABLE_RELIABILITY_QOS;
    }
    return dds::RELIABLE_RELIABILITY_QOS;
}

dds::DurabilityQosPolicyKind translate(Durability d) noexcept {
    switch (d) {
        case Durability::Volatile:       return dds::VOLATILE_DURABILITY_QOS;
        case Durability::TransientLocal: return dds::TRANSIENT_LOCAL_DURABILITY_QOS;
    }
    return dds::VOLATILE_DURABILITY_QOS;
}

}  // namespace

dds::DataWriterQos to_dds_qos(const PublisherQos& q) {
    dds::DataWriterQos out;
    out.reliability().kind = translate(q.reliability);
    out.durability().kind  = translate(q.durability);
    out.history().kind     = dds::KEEP_LAST_HISTORY_QOS;
    out.history().depth    = static_cast<int32_t>(q.history_depth);
    return out;
}

dds::DataReaderQos to_dds_qos(const SubscriptionQos& q) {
    dds::DataReaderQos out;
    out.reliability().kind = translate(q.reliability);
    out.durability().kind  = translate(q.durability);
    out.history().kind     = dds::KEEP_LAST_HISTORY_QOS;
    out.history().depth    = static_cast<int32_t>(q.history_depth);
    return out;
}

}  // namespace beams_ipc
