#include "src/fastdds/opaque_topic_type.h"

#include <cstring>

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;
namespace rtps = eprosima::fastdds::rtps;

namespace {

// 4-byte CDR encapsulation header: PL_CDR_LE in network order.
// Bytes 0..1 = encapsulation kind (0x00 0x01 = CDR_LE)
// Bytes 2..3 = options (0x00 0x00)
constexpr uint32_t kHeaderSize = 4u;

void write_header(uint8_t* dst) noexcept {
    dst[0] = 0x00;
    dst[1] = 0x01;
    dst[2] = 0x00;
    dst[3] = 0x00;
}

}  // namespace

OpaquePayloadType::OpaquePayloadType(const std::string& type_name) {
    set_name(type_name);
    // Worst-case serialized-size hint; the pool is dynamic (is_bounded()
    // returns false) so this is just a budgeting hint, not a hard limit.
    max_serialized_type_size = 64 * 1024;
    is_compute_key_provided = false;
}

bool OpaquePayloadType::serialize(const void* const data,
                                  rtps::SerializedPayload_t& payload,
                                  dds::DataRepresentationId_t /*data_representation*/) {
    const auto* buf = static_cast<const Buffer*>(data);
    if (!buf) return false;

    const uint32_t total = kHeaderSize + static_cast<uint32_t>(buf->size());
    if (payload.max_size < total) return false;

    write_header(payload.data);
    if (!buf->empty()) {
        std::memcpy(payload.data + kHeaderSize, buf->data(), buf->size());
    }
    payload.length = total;
    payload.encapsulation = 0x0001;  // CDR_LE
    return true;
}

bool OpaquePayloadType::deserialize(rtps::SerializedPayload_t& payload, void* data) {
    auto* buf = static_cast<Buffer*>(data);
    if (!buf) return false;
    if (payload.length < kHeaderSize) return false;

    const uint32_t body = payload.length - kHeaderSize;
    buf->resize(body);
    if (body > 0) {
        std::memcpy(buf->data(), payload.data + kHeaderSize, body);
    }
    return true;
}

uint32_t OpaquePayloadType::calculate_serialized_size(
    const void* const data,
    dds::DataRepresentationId_t /*data_representation*/) {
    const auto* buf = static_cast<const Buffer*>(data);
    if (!buf) return kHeaderSize;
    return kHeaderSize + static_cast<uint32_t>(buf->size());
}

void* OpaquePayloadType::create_data() {
    return new Buffer();
}

void OpaquePayloadType::delete_data(void* data) {
    delete static_cast<Buffer*>(data);
}

bool OpaquePayloadType::compute_key(rtps::SerializedPayload_t& /*payload*/,
                                    rtps::InstanceHandle_t& /*handle*/,
                                    bool /*force_md5*/) {
    return false;  // keyless topics
}

bool OpaquePayloadType::compute_key(const void* const /*data*/,
                                    rtps::InstanceHandle_t& /*handle*/,
                                    bool /*force_md5*/) {
    return false;  // keyless topics
}

}  // namespace beams_ipc
