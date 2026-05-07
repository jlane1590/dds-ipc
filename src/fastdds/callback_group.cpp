#include "src/fastdds/callback_group_impl.h"

namespace beams_ipc {

CallbackGroup::Impl::Impl() {
    worker_ = std::thread([this] { run_loop(); });
}

CallbackGroup::Impl::~Impl() {
    shutdown_and_join();
}

void CallbackGroup::Impl::post(std::function<void()> closure) {
    {
        std::lock_guard lock(mu_);
        if (!running_.load(std::memory_order_acquire)) return;
        queue_.push_back(std::move(closure));
    }
    cv_.notify_one();
}

void CallbackGroup::Impl::shutdown_and_join() noexcept {
    {
        std::lock_guard lock(mu_);
        if (!running_.load(std::memory_order_acquire)) return;
        running_.store(false, std::memory_order_release);
    }
    cv_.notify_all();
    if (worker_.joinable()) worker_.join();
}

void CallbackGroup::Impl::run_loop() {
    for (;;) {
        std::function<void()> closure;
        {
            std::unique_lock lock(mu_);
            cv_.wait(lock, [&] {
                return !queue_.empty() || !running_.load(std::memory_order_acquire);
            });
            if (queue_.empty()) {
                // Shutdown with no remaining work.
                return;
            }
            closure = std::move(queue_.front());
            queue_.pop_front();
        }
        // User callback runs outside the lock; FIFO is preserved because only
        // this thread pops and we run one closure to completion before the next.
        if (closure) closure();
    }
}

// ---- Public CallbackGroup wrappers -----------------------------------------

CallbackGroup::CallbackGroup() : impl_(std::make_unique<Impl>()) {}
CallbackGroup::~CallbackGroup() = default;

}  // namespace beams_ipc
