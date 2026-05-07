// Verifies non-default Transport modes carry pub/sub traffic between
// participants on the same host. The default SharedMemory transport is
// already exercised by pubsub_test and rpc_test.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "beams_ipc/error.h"
#include "beams_ipc/participant.h"
#include "beams_ipc/publisher.h"
#include "beams_ipc/qos.h"
#include "beams_ipc/serializer.h"
#include "beams_ipc/subscription.h"

namespace {

struct Ping { std::int32_t seq; };

}  // namespace

namespace beams_ipc {

template <>
struct Serializer<Ping> {
    static std::string_view type_name() noexcept { return "test::Ping"; }
    static Error serialize(const Ping& v, std::vector<std::byte>& out) {
        out.resize(sizeof(Ping));
        std::memcpy(out.data(), &v, sizeof(Ping));
        return Error::Ok;
    }
    static Error deserialize(std::span<const std::byte> b, Ping& out) {
        if (b.size() != sizeof(Ping)) return Error::DeserializationFailed;
        std::memcpy(&out, b.data(), sizeof(Ping));
        return Error::Ok;
    }
};

}  // namespace beams_ipc

namespace {

std::unique_ptr<beams_ipc::Participant> make_p(beams_ipc::Transport t,
                                               std::uint32_t domain,
                                               const std::string& name) {
    beams_ipc::ParticipantConfig cfg;
    cfg.transport        = t;
    cfg.domain_id        = domain;
    cfg.participant_name = name;
    std::unique_ptr<beams_ipc::Participant> p;
    EXPECT_EQ(beams_ipc::Participant::create(cfg, p), beams_ipc::Error::Ok);
    return p;
}

void run_round_trip(beams_ipc::Transport transport, std::uint32_t domain,
                    std::string_view topic, const std::string& tag) {
    using namespace std::chrono_literals;

    auto pub_p = make_p(transport, domain, tag + "_pub");
    auto sub_p = make_p(transport, domain, tag + "_sub");
    ASSERT_TRUE(pub_p && sub_p);

    constexpr std::int32_t kCount = 10;

    std::mutex mu;
    std::condition_variable cv;
    std::vector<Ping> received;

    beams_ipc::SubscriptionQos sqos;
    sqos.history_depth = kCount * 2;
    std::unique_ptr<beams_ipc::Subscription> sub;
    auto se = sub_p->create_subscription<Ping>(
        topic, sqos, sub_p->default_group(),
        [&](const Ping& p) {
            std::lock_guard lk(mu);
            received.push_back(p);
            if (received.size() == kCount) cv.notify_all();
        },
        sub);
    ASSERT_EQ(se, beams_ipc::Error::Ok);

    beams_ipc::PublisherQos pqos;
    pqos.history_depth = kCount * 2;
    std::unique_ptr<beams_ipc::Publisher<Ping>> pub;
    ASSERT_EQ(pub_p->create_publisher<Ping>(topic, pqos, pub),
              beams_ipc::Error::Ok);

    std::this_thread::sleep_for(800ms);  // discovery (UDP needs a bit more)

    for (std::int32_t i = 0; i < kCount; ++i) {
        ASSERT_EQ(pub->publish(Ping{i}), beams_ipc::Error::Ok);
    }

    std::unique_lock lk(mu);
    bool got_all = cv.wait_for(lk, 5s, [&] {
        return received.size() == static_cast<std::size_t>(kCount);
    });
    EXPECT_TRUE(got_all)
        << tag << ": expected " << kCount << " messages, got " << received.size();
    for (std::size_t i = 0; i < received.size() && i < static_cast<std::size_t>(kCount); ++i) {
        EXPECT_EQ(received[i].seq, static_cast<std::int32_t>(i));
    }
}

}  // namespace

TEST(TransportTest, UdpLocalhostRoundTrip) {
    run_round_trip(beams_ipc::Transport::UdpLocalhost,
                   /*domain=*/61, "test/udp_localhost", "udp_local");
}

TEST(TransportTest, NetworkRoundTrip) {
    run_round_trip(beams_ipc::Transport::Network,
                   /*domain=*/62, "test/network", "network");
}
