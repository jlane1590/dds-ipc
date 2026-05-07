#include "src/fastdds/subscription_impl.h"

#include <cstddef>
#include <utility>
#include <vector>

#include <fastdds/dds/subscriber/SampleInfo.hpp>
#include <fastdds/dds/subscriber/Subscriber.hpp>

#include "src/fastdds/callback_group_impl.h"

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;

void SubscriptionListener::on_data_available(dds::DataReader* reader) {
    auto impl = owner_.lock();
    if (!impl || impl->shutting_down.load(std::memory_order_acquire)) return;

    // Pull every available sample now; bytes copied out of the DDS pool here.
    // Anything heavier (deserialize, user callback) is posted to the
    // CallbackGroup so the DDS internal thread is not held up.
    for (;;) {
        std::vector<std::byte> bytes;
        dds::SampleInfo info;
        auto rc = reader->take_next_sample(static_cast<void*>(&bytes), &info);
        if (rc == dds::RETCODE_NO_DATA) return;
        if (rc != dds::RETCODE_OK) return;
        if (!info.valid_data) continue;

        // Closure holds a weak_ptr; if the user drops the Subscription before
        // this closure runs, the lock will fail and the closure no-ops.
        auto weak = owner_;
        auto closure = [weak, payload = std::move(bytes)]() mutable {
            auto live = weak.lock();
            if (!live || live->shutting_down.load(std::memory_order_acquire)) return;
            if (live->on_bytes) {
                live->on_bytes(std::span<const std::byte>(payload.data(), payload.size()));
            }
        };
        impl->group->native_impl()->post(std::move(closure));
    }
}

Subscription::Impl::Impl() = default;

Subscription::Impl::~Impl() {
    shutting_down.store(true, std::memory_order_release);

    if (dds_reader && dds_subscriber) {
        // Disable the listener first so no new closures are posted after we
        // start tearing the reader down.
        dds_reader->set_listener(nullptr);
        dds_subscriber->delete_datareader(dds_reader);
        dds_reader = nullptr;
    }
    // Topic + Subscriber + listener are released by their owners.
    listener.reset();
}

Subscription::Subscription() : impl_(std::make_shared<Impl>()) {}
Subscription::~Subscription() = default;

}  // namespace beams_ipc
