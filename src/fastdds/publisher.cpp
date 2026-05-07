#include "src/fastdds/publisher_impl.h"

#include <vector>

#include <fastdds/dds/publisher/Publisher.hpp>

#include "beams_ipc/publisher.h"

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;

BasicPublisher::Impl::~Impl() {
    if (dds_writer && dds_publisher) {
        dds_publisher->delete_datawriter(dds_writer);
    }
    // Topic + Publisher entities are owned by Participant; do not delete here.
}

BasicPublisher::BasicPublisher() : impl_(std::make_unique<Impl>()) {}
BasicPublisher::~BasicPublisher() = default;

Error BasicPublisher::publish_bytes(std::span<const std::byte> bytes) {
    if (!impl_ || !impl_->dds_writer) return Error::NotInitialized;

    // The DataWriter::write API takes a non-const void*, but the underlying
    // serialize() does not mutate the source. We hand it a temporary that
    // owns a copy of the bytes so the cast is safe.
    std::vector<std::byte> sample(bytes.begin(), bytes.end());
    auto rc = impl_->dds_writer->write(static_cast<void*>(&sample));
    return rc == eprosima::fastdds::dds::RETCODE_OK ? Error::Ok : Error::TransportError;
}

}  // namespace beams_ipc
