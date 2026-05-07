#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <thread>
#include <unordered_map>
#include <vector>

#include <fastdds/dds/publisher/DataWriter.hpp>
#include <fastdds/dds/subscriber/DataReader.hpp>
#include <fastdds/dds/subscriber/DataReaderListener.hpp>
#include <fastdds/dds/topic/Topic.hpp>

#include "beams_ipc/callback_group.h"
#include "beams_ipc/service_client.h"
#include "src/fastdds/service_wire.h"

namespace beams_ipc {

class ServiceClientReplyListener;

struct BasicServiceClient::Impl {
    Impl() = default;
    ~Impl();

    Impl(const Impl&)            = delete;
    Impl& operator=(const Impl&) = delete;

    // Inline callback type used internally; bytes may not outlive the call.
    using InlineCallback = std::function<void(Error, std::span<const std::byte>)>;

    // Issue an async request whose callback is invoked INLINE on the reply
    // listener thread (or the timeout thread). Used directly for sync calls
    // and as the building block for the public group-dispatched call_async.
    Error call_inline(std::span<const std::byte>     request_bytes,
                      std::chrono::milliseconds      timeout,
                      InlineCallback                 on_reply);

    void on_reply_arrived(std::span<const std::byte> wire);
    void shutdown_and_join() noexcept;

    // Configured by Participant during creation.
    eprosima::fastdds::dds::DomainParticipant* dds_participant{nullptr};
    eprosima::fastdds::dds::Publisher*         dds_publisher{nullptr};
    eprosima::fastdds::dds::Subscriber*        dds_subscriber{nullptr};
    eprosima::fastdds::dds::Topic*             request_topic{nullptr};
    eprosima::fastdds::dds::Topic*             reply_topic{nullptr};
    eprosima::fastdds::dds::DataWriter*        request_writer{nullptr};
    eprosima::fastdds::dds::DataReader*        reply_reader{nullptr};

    CallbackGroup*                             group{nullptr};
    std::unique_ptr<ServiceClientReplyListener> listener;

private:
    void timeout_loop();

    struct InFlight {
        std::chrono::steady_clock::time_point deadline;
        InlineCallback                        on_reply;
    };

    std::mutex                                  mu_;
    std::condition_variable                     cv_;
    std::unordered_map<UuidKey, InFlight>       in_flight_;
    UuidGenerator                               uuid_gen_;
    std::atomic<bool>                           shutting_down_{false};
    std::thread                                 timeout_thread_;
    bool                                        timeout_started_{false};
};

class ServiceClientReplyListener final : public eprosima::fastdds::dds::DataReaderListener {
public:
    explicit ServiceClientReplyListener(BasicServiceClient::Impl* owner) noexcept
        : owner_(owner) {}
    void on_data_available(eprosima::fastdds::dds::DataReader* reader) override;
private:
    BasicServiceClient::Impl* owner_;
};

}  // namespace beams_ipc
