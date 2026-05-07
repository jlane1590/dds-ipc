#pragma once

#include <concepts>
#include <cstddef>
#include <span>
#include <string_view>
#include <vector>

#include "beams_ipc/error.h"

namespace beams_ipc {

template <class T>
struct Serializer;

template <class T>
concept Serializable =
    requires(const T& v,
             std::span<const std::byte> bytes,
             std::vector<std::byte>& out_buffer,
             T& out_value) {
        { Serializer<T>::type_name()                } -> std::convertible_to<std::string_view>;
        { Serializer<T>::serialize(v, out_buffer)   } -> std::same_as<Error>;
        { Serializer<T>::deserialize(bytes, out_value) } -> std::same_as<Error>;
    };

}  // namespace beams_ipc
