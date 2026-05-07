#include "src/fastdds/service_server_impl.h"

#include <utility>
#include <vector>

#include <fastdds/dds/publisher/Publisher.hpp>
#include <fastdds/dds/subscriber/SampleInfo.hpp>
#include <fastdds/dds/subscriber/Subscriber.hpp>

#include "src/fastdds/callback_group_impl.h"
#include "src/fastdds/service_wire.h"

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;

void ServiceServerRequestListener::on_data_available(dds::DataReader* reader) {
    if (!owner_ || owner_->shutting_down.load(std::memory_order_acquire)) return;

    for (;;) {
        std::vector<std::byte> wire;
        dds::SampleInfo info;
        auto rc = reader->take_next_sample(static_cast<void*>(&wire), &info);
        if (rc == dds::RETCODE_NO_DATA) return;
        if (rc != dds::RETCODE_OK) return;
        if (!info.valid_data) continue;

        auto* impl = owner_;
        auto closure = [impl, wire = std::move(wire)]() mutable {
            if (impl->shutting_down.load(std::memory_order_acquire)) return;

            Uuid uuid;
            std::span<const std::byte> body;
            if (!decode_request(wire, uuid, body)) return;

            std::vector<std::byte> reply_body;
            Error result_err = Error::Internal;
            if (impl->handler) {
                result_err = impl->handler(body, reply_body);
            }

            auto reply_wire = encode_reply(uuid, result_err,
                std::span<const std::byte>(reply_body.data(), reply_body.size()));

            if (impl->reply_writer) {
                impl->reply_writer->write(static_cast<void*>(&reply_wire));
            }
        };
        impl->group->native_impl()->post(std::move(closure));
    }
}

BasicServiceServer::Impl::~Impl() {
    shutting_down.store(true, std::memory_order_release);

    if (request_reader && dds_subscriber) {
        request_reader->set_listener(nullptr);
        dds_subscriber->delete_datareader(request_reader);
        request_reader = nullptr;
    }
    if (reply_writer && dds_publisher) {
        dds_publisher->delete_datawriter(reply_writer);
        reply_writer = nullptr;
    }
    listener.reset();
}

BasicServiceServer::BasicServiceServer() : impl_(std::make_unique<Impl>()) {}
BasicServiceServer::~BasicServiceServer() = default;

}  // namespace beams_ipc
