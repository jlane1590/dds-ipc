#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

#include "beams_ipc/callback_group.h"

namespace beams_ipc {

// Single dispatcher thread + FIFO closure queue. Drains until shutdown is
// requested; destructor signals shutdown and joins.
//
// post() is the only way work enters a group. The user-facing Subscription /
// ServiceServer / ServiceClient implementations call post() from Fast-DDS
// listener threads; user callbacks then run on the worker.
struct CallbackGroup::Impl {
    Impl();
    ~Impl();

    Impl(const Impl&)            = delete;
    Impl& operator=(const Impl&) = delete;

    void post(std::function<void()> closure);

    // Drains pending closures and joins the worker. Idempotent.
    void shutdown_and_join() noexcept;

private:
    void run_loop();

    std::mutex                          mu_;
    std::condition_variable             cv_;
    std::deque<std::function<void()>>   queue_;
    std::atomic<bool>                   running_{true};
    std::thread                         worker_;
};

}  // namespace beams_ipc
