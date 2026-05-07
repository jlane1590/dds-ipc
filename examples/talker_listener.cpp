// Single binary that acts as either talker or listener depending on argv.
//
//   ./talker_listener talk                 # publishes a SensorReading every 200ms
//   ./talker_listener listen               # prints every received SensorReading
//
// Demonstrates how to define a custom message type with a mix of fixed-size
// primitives and variable-length sequences, and how to write a Serializer<T>
// specialization that turns it into the byte buffer the library transports.
//
// Both processes use the same domain ID and shared-memory transport, so they
// communicate locally without any networking.
//
// Troubleshooting: Fast-DDS leaves shared-memory segments in /dev/shm. If a
// previous run was killed ungracefully, stale `fastdds_*` files in /dev/shm
// can block discovery for new participants. If talker and listener don't see
// each other, run:
//
//     rm -f /dev/shm/fastdds_* /dev/shm/sem.fastdds_*
//
// To avoid the SHM cleanup problem entirely in production, set
// `cfg.transport = beams_ipc::Transport::UdpLocalhost`. UDP loopback has no
// /dev/shm state at the cost of slightly higher latency than shared memory.

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <csignal>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "beams_ipc/error.h"
#include "beams_ipc/participant.h"
#include "beams_ipc/publisher.h"
#include "beams_ipc/qos.h"
#include "beams_ipc/serializer.h"
#include "beams_ipc/subscription.h"

// ---------------------------------------------------------------------------
// User-defined message type.
//
// SensorReading exercises the common shapes a Serializer has to handle:
// fixed-width signed and unsigned integers, floating-point, a bool, a
// variable-length string, and a variable-length sequence of doubles.
// ---------------------------------------------------------------------------

namespace example {

enum class SensorKind : std::uint8_t {
    Thermometer = 0,
    Barometer   = 1,
    IMU         = 2,
};

struct SensorReading {
    std::int64_t        timestamp_ns;     // monotonic timestamp
    std::uint32_t       sensor_id;        // device id
    SensorKind          kind;             // 1-byte enum
    bool                calibrated;       // 1 byte
    double              temperature_c;
    double              pressure_kpa;
    std::string         label;            // variable-length text
    std::vector<double> raw_samples;      // variable-length sequence
};

}  // namespace example

// ---------------------------------------------------------------------------
// Serializer<example::SensorReading> specialization.
//
// Wire layout is little-endian, packed, with 4-byte length prefixes for
// variable-length fields:
//
//   int64   timestamp_ns
//   uint32  sensor_id
//   uint8   kind
//   uint8   calibrated
//   double  temperature_c
//   double  pressure_kpa
//   uint32  label_len      ; uint8[label_len]   label
//   uint32  samples_count  ; double[samples_count] raw_samples
// ---------------------------------------------------------------------------

namespace beams_ipc {

namespace {

template <class T>
void append_pod(std::vector<std::byte>& out, const T& v) {
    static_assert(std::is_trivially_copyable_v<T>);
    auto* src = reinterpret_cast<const std::byte*>(&v);
    out.insert(out.end(), src, src + sizeof(T));
}

template <class T>
bool read_pod(std::span<const std::byte>& cursor, T& v) {
    if (cursor.size() < sizeof(T)) return false;
    std::memcpy(&v, cursor.data(), sizeof(T));
    cursor = cursor.subspan(sizeof(T));
    return true;
}

void append_bytes(std::vector<std::byte>& out, const void* p, std::size_t n) {
    auto* src = reinterpret_cast<const std::byte*>(p);
    out.insert(out.end(), src, src + n);
}

bool read_bytes(std::span<const std::byte>& cursor, void* p, std::size_t n) {
    if (cursor.size() < n) return false;
    std::memcpy(p, cursor.data(), n);
    cursor = cursor.subspan(n);
    return true;
}

}  // namespace

template <>
struct Serializer<example::SensorReading> {
    static std::string_view type_name() noexcept { return "example::SensorReading"; }

    static Error serialize(const example::SensorReading& v, std::vector<std::byte>& out) {
        out.clear();

        append_pod(out, v.timestamp_ns);
        append_pod(out, v.sensor_id);
        append_pod(out, static_cast<std::uint8_t>(v.kind));
        append_pod(out, static_cast<std::uint8_t>(v.calibrated ? 1 : 0));
        append_pod(out, v.temperature_c);
        append_pod(out, v.pressure_kpa);

        // Variable-length string: length prefix + raw bytes.
        const auto label_len = static_cast<std::uint32_t>(v.label.size());
        append_pod(out, label_len);
        append_bytes(out, v.label.data(), v.label.size());

        // Variable-length sequence: count prefix + packed doubles.
        const auto samples_count = static_cast<std::uint32_t>(v.raw_samples.size());
        append_pod(out, samples_count);
        if (samples_count > 0) {
            append_bytes(out, v.raw_samples.data(), samples_count * sizeof(double));
        }
        return Error::Ok;
    }

    static Error deserialize(std::span<const std::byte> bytes, example::SensorReading& out) {
        auto cursor = bytes;

        std::uint8_t kind_byte = 0;
        std::uint8_t calibrated_byte = 0;
        std::uint32_t label_len = 0;
        std::uint32_t samples_count = 0;

        if (!read_pod(cursor, out.timestamp_ns))   return Error::DeserializationFailed;
        if (!read_pod(cursor, out.sensor_id))      return Error::DeserializationFailed;
        if (!read_pod(cursor, kind_byte))          return Error::DeserializationFailed;
        if (!read_pod(cursor, calibrated_byte))    return Error::DeserializationFailed;
        if (!read_pod(cursor, out.temperature_c))  return Error::DeserializationFailed;
        if (!read_pod(cursor, out.pressure_kpa))   return Error::DeserializationFailed;
        if (!read_pod(cursor, label_len))          return Error::DeserializationFailed;

        out.kind       = static_cast<example::SensorKind>(kind_byte);
        out.calibrated = calibrated_byte != 0;

        out.label.resize(label_len);
        if (!read_bytes(cursor, out.label.data(), label_len)) return Error::DeserializationFailed;

        if (!read_pod(cursor, samples_count))      return Error::DeserializationFailed;
        out.raw_samples.resize(samples_count);
        if (samples_count > 0) {
            if (!read_bytes(cursor, out.raw_samples.data(), samples_count * sizeof(double))) {
                return Error::DeserializationFailed;
            }
        }
        return Error::Ok;
    }
};

}  // namespace beams_ipc

// ---------------------------------------------------------------------------
// Talker / listener.
// ---------------------------------------------------------------------------

namespace {

std::atomic<bool> g_running{true};
void on_signal(int) { g_running = false; }

constexpr std::string_view kTopic    = "sensor/reading";
constexpr std::uint32_t    kDomainId = 17;

const char* kind_name(example::SensorKind k) {
    switch (k) {
        case example::SensorKind::Thermometer: return "thermometer";
        case example::SensorKind::Barometer:   return "barometer";
        case example::SensorKind::IMU:         return "imu";
    }
    return "?";
}

void print_reading(const example::SensorReading& r) {
    std::cout << "listener: t=" << r.timestamp_ns << "ns"
              << " id=" << r.sensor_id
              << " kind=" << kind_name(r.kind)
              << " cal=" << (r.calibrated ? "y" : "n")
              << " T=" << std::fixed << std::setprecision(2) << r.temperature_c << "C"
              << " P=" << r.pressure_kpa << "kPa"
              << " label='" << r.label << "'"
              << " samples=[" << r.raw_samples.size() << "]";
    if (!r.raw_samples.empty()) {
        std::cout << " { ";
        for (std::size_t i = 0; i < r.raw_samples.size(); ++i) {
            std::cout << r.raw_samples[i] << (i + 1 == r.raw_samples.size() ? " " : ", ");
        }
        std::cout << "}";
    }
    std::cout << std::endl;
}

example::SensorReading synthesize(std::int64_t i) {
    using namespace std::chrono;
    const auto now_ns =
        duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();

    example::SensorReading r{};
    r.timestamp_ns  = now_ns;
    r.sensor_id     = 42;
    r.kind          = static_cast<example::SensorKind>(i % 3);
    r.calibrated    = (i % 5) != 0;
    r.temperature_c = 20.0 + 5.0 * std::sin(static_cast<double>(i) * 0.1);
    r.pressure_kpa  = 101.325 + 0.5 * std::cos(static_cast<double>(i) * 0.1);
    r.label         = "tick-" + std::to_string(i);
    r.raw_samples   = {
        static_cast<double>(i),
        std::sin(static_cast<double>(i) * 0.1),
        std::cos(static_cast<double>(i) * 0.1),
    };
    return r;
}

int run_talker() {
    beams_ipc::ParticipantConfig cfg;
    cfg.domain_id        = kDomainId;
    cfg.transport        = beams_ipc::Transport::SharedMemory;
    cfg.participant_name = "talker";

    std::unique_ptr<beams_ipc::Participant> p;
    if (auto e = beams_ipc::Participant::create(cfg, p); e != beams_ipc::Error::Ok) {
        std::cerr << "create participant: " << beams_ipc::error_message(e) << "\n";
        return 1;
    }

    std::unique_ptr<beams_ipc::Publisher<example::SensorReading>> pub;
    beams_ipc::PublisherQos qos;
    if (auto e = p->create_publisher<example::SensorReading>(kTopic, qos, pub);
        e != beams_ipc::Error::Ok) {
        std::cerr << "create publisher: " << beams_ipc::error_message(e) << "\n";
        return 1;
    }

    std::cout << "talker: publishing SensorReading on topic '" << kTopic
              << "' every 200ms (Ctrl-C to exit)" << std::endl;

    std::int64_t i = 0;
    while (g_running) {
        auto r = synthesize(i++);
        if (auto e = pub->publish(r); e != beams_ipc::Error::Ok) {
            std::cerr << "talker: publish failed: " << beams_ipc::error_message(e) << "\n";
        } else {
            std::cout << "talker: sent " << r.label
                      << " (T=" << std::fixed << std::setprecision(2) << r.temperature_c
                      << "C, " << r.raw_samples.size() << " samples)" << std::endl;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    return 0;
}

int run_listener() {
    beams_ipc::ParticipantConfig cfg;
    cfg.domain_id        = kDomainId;
    cfg.transport        = beams_ipc::Transport::SharedMemory;
    cfg.participant_name = "listener";

    std::unique_ptr<beams_ipc::Participant> p;
    if (auto e = beams_ipc::Participant::create(cfg, p); e != beams_ipc::Error::Ok) {
        std::cerr << "create participant: " << beams_ipc::error_message(e) << "\n";
        return 1;
    }

    std::unique_ptr<beams_ipc::Subscription> sub;
    beams_ipc::SubscriptionQos qos;
    auto rc = p->create_subscription<example::SensorReading>(
        kTopic, qos, p->default_group(),
        [](const example::SensorReading& r) { print_reading(r); },
        sub);
    if (rc != beams_ipc::Error::Ok) {
        std::cerr << "create subscription: " << beams_ipc::error_message(rc) << "\n";
        return 1;
    }

    std::cout << "listener: waiting on topic '" << kTopic << "' (Ctrl-C to exit)" << std::endl;
    while (g_running) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    if (argc < 2) {
        std::cerr << "usage: " << argv[0] << " talk | listen\n";
        return 2;
    }
    std::string_view mode(argv[1]);
    if (mode == "talk")   return run_talker();
    if (mode == "listen") return run_listener();
    std::cerr << "unknown mode: " << mode << "\n";
    return 2;
}
