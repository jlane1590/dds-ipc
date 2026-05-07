#include "src/fastdds/service_client_impl.h"

#include <algorithm>
#include <utility>

#include <fastdds/dds/publisher/Publisher.hpp>
#include <fastdds/dds/subscriber/SampleInfo.hpp>
#include <fastdds/dds/subscriber/Subscriber.hpp>

#include "beams_ipc/error.h"
#include "src/fastdds/callback_group_impl.h"

namespace beams_ipc {

namespace dds = eprosima::fastdds::dds;

void ServiceClientReplyListener::on_data_available(dds::DataReader* reader) {
    if (!owner_) return;
    for (;;) {
        std::vector<std::byte> bytes;
        dds::SampleInfo info;
        auto rc = reader->take_next_sample(static_cast<void*>(&bytes), &info);
        if (rc == dds::RETCODE_NO_DATA) return;
        if (rc != dds::RETCODE_OK) return;
        if (!info.valid_data) continue;

        owner_->on_reply_arrived(std::span<const std::byte>(bytes.data(), bytes.size()));
    }
}

BasicServiceClient::Impl::~Impl() {
    shutdown_and_join();

    if (reply_reader && dds_subscriber) {
        reply_reader->set_listener(nullptr);
        dds_subscriber->delete_datareader(reply_reader);
    }
    if (request_writer && dds_publisher) {
        dds_publisher->delete_datawriter(request_writer);
    }
    listener.reset();
}

void BasicServiceClient::Impl::shutdown_and_join() noexcept {
    {
        std::lock_guard lk(mu_);
        if (shutting_down_.load(std::memory_order_acquire)) return;
        shutting_down_.store(true, std::memory_order_release);
    }
    cv_.notify_all();
    if (timeout_thread_.joinable()) timeout_thread_.join();

    // Fire any remaining in-flight callbacks with Shutdown.
    decltype(in_flight_) leftover;
    {
        std::lock_guard lk(mu_);
        leftover.swap(in_flight_);
    }
    for (auto& [_, ifl] : leftover) {
        if (ifl.on_reply) ifl.on_reply(Error::Shutdown, {});
    }
}

Error BasicServiceClient::Impl::call_inline(std::span<const std::byte> request_bytes,
                                            std::chrono::milliseconds timeout,
                                            InlineCallback on_reply) {
    if (!request_writer) return Error::NotInitialized;
    if (shutting_down_.load(std::memory_order_acquire)) return Error::Shutdown;
    if (timeout.count() <= 0) return Error::InvalidArgument;

    Uuid uuid;
    {
        std::lock_guard lk(mu_);
        uuid = uuid_gen_.next();
        in_flight_.emplace(to_key(uuid), InFlight{
            std::chrono::steady_clock::now() + timeout,
            std::move(on_reply),
        });

        if (!timeout_started_) {
            timeout_thread_ = std::thread([this] { timeout_loop(); });
            timeout_started_ = true;
        }
    }
    cv_.notify_all();

    auto wire = encode_request(uuid, request_bytes);
    auto rc = request_writer->write(static_cast<void*>(&wire));
    if (rc != dds::RETCODE_OK) {
        // Roll back the in-flight entry and report the transport error.
        InlineCallback dropped;
        {
            std::lock_guard lk(mu_);
            auto it = in_flight_.find(to_key(uuid));
            if (it != in_flight_.end()) {
                dropped = std::move(it->second.on_reply);
                in_flight_.erase(it);
            }
        }
        if (dropped) dropped(Error::TransportError, {});
        return Error::TransportError;
    }
    return Error::Ok;
}

void BasicServiceClient::Impl::on_reply_arrived(std::span<const std::byte> wire) {
    Uuid uuid;
    Error server_err = Error::Ok;
    std::span<const std::byte> body;
    if (!decode_reply(wire, uuid, server_err, body)) return;

    InlineCallback cb;
    {
        std::lock_guard lk(mu_);
        auto it = in_flight_.find(to_key(uuid));
        if (it == in_flight_.end()) return;  // already timed out / shutdown
        cb = std::move(it->second.on_reply);
        in_flight_.erase(it);
    }
    if (cb) cb(server_err, body);
}

void BasicServiceClient::Impl::timeout_loop() {
    std::unique_lock lk(mu_);
    while (!shutting_down_.load(std::memory_order_acquire)) {
        auto next_deadline = std::chrono::steady_clock::time_point::max();
        for (auto& [_, ifl] : in_flight_) {
            next_deadline = std::min(next_deadline, ifl.deadline);
        }

        if (next_deadline == std::chrono::steady_clock::time_point::max()) {
            cv_.wait(lk, [&] {
                return shutting_down_.load() || !in_flight_.empty();
            });
        } else {
            cv_.wait_until(lk, next_deadline, [&] {
                return shutting_down_.load();
            });
        }
        if (shutting_down_.load(std::memory_order_acquire)) return;

        auto now = std::chrono::steady_clock::now();
        std::vector<InlineCallback> expired;
        for (auto it = in_flight_.begin(); it != in_flight_.end();) {
            if (it->second.deadline <= now) {
                expired.push_back(std::move(it->second.on_reply));
                it = in_flight_.erase(it);
            } else {
                ++it;
            }
        }

        if (!expired.empty()) {
            lk.unlock();
            for (auto& cb : expired) {
                if (cb) cb(Error::Timeout, {});
            }
            lk.lock();
        }
    }
}

// ---- Public BasicServiceClient wrappers ------------------------------------

BasicServiceClient::BasicServiceClient() : impl_(std::make_unique<Impl>()) {}
BasicServiceClient::~BasicServiceClient() = default;

Error BasicServiceClient::call_sync(std::span<const std::byte> request_bytes,
                                    std::chrono::milliseconds timeout,
                                    std::vector<std::byte>& reply_out) {
    std::mutex local_mu;
    std::condition_variable local_cv;
    bool                done = false;
    Error               err  = Error::Internal;
    std::vector<std::byte> rep;

    auto cb = [&](Error e, std::span<const std::byte> body) {
        std::lock_guard lk(local_mu);
        err = e;
        if (e == Error::Ok) rep.assign(body.begin(), body.end());
        done = true;
        local_cv.notify_one();
    };

    if (auto e = impl_->call_inline(request_bytes, timeout, cb); e != Error::Ok) {
        return e;
    }

    std::unique_lock lk(local_mu);
    local_cv.wait(lk, [&] { return done; });

    if (err == Error::Ok) reply_out = std::move(rep);
    return err;
}

Error BasicServiceClient::call_async(std::span<const std::byte> request_bytes,
                                     std::chrono::milliseconds timeout,
                                     ReplyCallback on_reply) {
    auto* group = impl_->group;
    if (!group) return Error::NotInitialized;

    auto inline_cb = [group, h = std::move(on_reply)]
                     (Error e, std::span<const std::byte> body) {
        std::vector<std::byte> body_copy(body.begin(), body.end());
        group->native_impl()->post([h, e, body_copy = std::move(body_copy)] {
            h(e, std::span<const std::byte>(body_copy.data(), body_copy.size()));
        });
    };
    return impl_->call_inline(request_bytes, timeout, std::move(inline_cb));
}

}  // namespace beams_ipc
