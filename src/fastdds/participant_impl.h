#pragma once

#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include <fastdds/dds/domain/DomainParticipant.hpp>
#include <fastdds/dds/publisher/Publisher.hpp>
#include <fastdds/dds/subscriber/Subscriber.hpp>
#include <fastdds/dds/topic/Topic.hpp>
#include <fastdds/dds/topic/TypeSupport.hpp>

#include "beams_ipc/callback_group.h"
#include "beams_ipc/participant.h"

namespace beams_ipc {

struct Participant::Impl {
    Impl();
    ~Impl();

    Impl(const Impl&)            = delete;
    Impl& operator=(const Impl&) = delete;

    [[nodiscard]] static Error create(const ParticipantConfig& cfg,
                                      std::unique_ptr<Impl>& out);

    eprosima::fastdds::dds::DomainParticipant* dds_participant() noexcept {
        return dds_participant_;
    }
    eprosima::fastdds::dds::Publisher* dds_publisher() noexcept {
        return dds_publisher_;
    }
    eprosima::fastdds::dds::Subscriber* dds_subscriber() noexcept {
        return dds_subscriber_;
    }

    CallbackGroup& default_group() noexcept { return *default_group_; }

    Error create_callback_group(CallbackGroup*& out);

    // Registers an OpaquePayloadType under `type_name` if not already done,
    // then returns (creates if needed) a Topic with the given (topic_name,
    // type_name) pair.
    Error get_or_create_topic(const std::string& topic_name,
                              const std::string& type_name,
                              eprosima::fastdds::dds::Topic*& out_topic);

private:
    Error register_type_locked(const std::string& type_name);

    eprosima::fastdds::dds::DomainParticipant* dds_participant_{nullptr};
    eprosima::fastdds::dds::Publisher*         dds_publisher_{nullptr};
    eprosima::fastdds::dds::Subscriber*        dds_subscriber_{nullptr};

    // Topic / type registry. A second pub/sub on the same topic name reuses
    // the existing Topic and TypeSupport.
    std::mutex                                                              registry_mu_;
    std::unordered_map<std::string, eprosima::fastdds::dds::TypeSupport>    types_;
    std::unordered_map<std::string, eprosima::fastdds::dds::Topic*>         topics_;

    // Callback groups (default at index 0).
    std::mutex                                  groups_mu_;
    std::vector<std::unique_ptr<CallbackGroup>> groups_;
    CallbackGroup*                              default_group_{nullptr};
};

}  // namespace beams_ipc
