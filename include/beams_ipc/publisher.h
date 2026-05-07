#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "beams_ipc/error.h"
#include "beams_ipc/serializer.h"

namespace beams_ipc {

namespace detail { struct LibraryInternal; }

// Type-erased publisher: writes opaque byte buffers onto a topic. Created by
// Participant; lifetime ends when the user drops the handle.
class BasicPublisher {
public:
    ~BasicPublisher();

    BasicPublisher(const BasicPublisher&)            = delete;
    BasicPublisher& operator=(const BasicPublisher&) = delete;

    Error publish_bytes(std::span<const std::byte> bytes);

    // Internal: opaque handle to the bridge implementation.
    struct Impl;
    Impl* native_impl() noexcept { return impl_.get(); }

private:
    friend struct detail::LibraryInternal;
    BasicPublisher();
    std::unique_ptr<Impl> impl_;
};

// Typed publisher. Serializes T via Serializer<T> into a byte buffer and hands
// the bytes to a BasicPublisher. The DDS implementation is fully hidden.
template <Serializable T>
class Publisher {
public:
    explicit Publisher(std::unique_ptr<BasicPublisher> base) : base_(std::move(base)) {}

    Publisher(const Publisher&)            = delete;
    Publisher& operator=(const Publisher&) = delete;

    Error publish(const T& value) {
        thread_local std::vector<std::byte> buf;
        buf.clear();
        Error e = Serializer<T>::serialize(value, buf);
        if (e != Error::Ok) return e;
        return base_->publish_bytes(std::span<const std::byte>(buf.data(), buf.size()));
    }

private:
    std::unique_ptr<BasicPublisher> base_;
};

}  // namespace beams_ipc
