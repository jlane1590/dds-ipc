#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include <fastdds/dds/topic/TopicDataType.hpp>
#include <fastdds/rtps/common/SerializedPayload.hpp>

namespace beams_ipc {

// Topic data type whose user-side representation is `std::vector<std::byte>`.
// All beams_ipc topics share this type implementation; per-topic distinction
// is by the registered name (set via set_name() to Serializer<T>::type_name()).
//
// Wire layout: 4-byte CDR representation header followed by the user payload
// bytes verbatim. Encapsulation is fixed at CDR_LE so all peers agree.
class OpaquePayloadType : public eprosima::fastdds::dds::TopicDataType {
public:
    using Buffer = std::vector<std::byte>;

    explicit OpaquePayloadType(const std::string& type_name);
    ~OpaquePayloadType() override = default;

    bool serialize(const void* const data,
                   eprosima::fastdds::rtps::SerializedPayload_t& payload,
                   eprosima::fastdds::dds::DataRepresentationId_t data_representation) override;

    bool deserialize(eprosima::fastdds::rtps::SerializedPayload_t& payload,
                     void* data) override;

    uint32_t calculate_serialized_size(
        const void* const data,
        eprosima::fastdds::dds::DataRepresentationId_t data_representation) override;

    void* create_data() override;
    void delete_data(void* data) override;

    bool compute_key(eprosima::fastdds::rtps::SerializedPayload_t& payload,
                     eprosima::fastdds::rtps::InstanceHandle_t& handle,
                     bool force_md5 = false) override;

    bool compute_key(const void* const data,
                     eprosima::fastdds::rtps::InstanceHandle_t& handle,
                     bool force_md5 = false) override;

    // Opaque buffers have no compile-time bound; tell Fast-DDS so it uses a
    // dynamic payload pool rather than preallocating per-history-slot space.
    bool is_bounded() const override { return false; }

    // Bytes are not memcpy-friendly through a representation header; let the
    // pool know it must call serialize() rather than use the plain fast path.
    bool is_plain(eprosima::fastdds::dds::DataRepresentationId_t) const override {
        return false;
    }
};

}  // namespace beams_ipc
