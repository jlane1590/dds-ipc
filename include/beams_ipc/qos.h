#pragma once

#include <cstddef>

namespace beams_ipc {

enum class Reliability {
    BestEffort,
    Reliable,
};

enum class Durability {
    Volatile,
    TransientLocal,
};

struct PublisherQos {
    Reliability reliability  = Reliability::Reliable;
    Durability  durability   = Durability::Volatile;
    std::size_t history_depth = 10;
};

struct SubscriptionQos {
    Reliability reliability  = Reliability::Reliable;
    Durability  durability   = Durability::Volatile;
    std::size_t history_depth = 10;
};

struct ServiceQos {
    Reliability reliability  = Reliability::Reliable;
    std::size_t history_depth = 10;
};

}  // namespace beams_ipc
