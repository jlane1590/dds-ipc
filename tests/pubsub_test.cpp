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

#include "dds_ipc/error.h"
#include "dds_ipc/participant.h"
#include "dds_ipc/publisher.h"
#include "dds_ipc/qos.h"
#include "dds_ipc/serializer.h"
#include "dds_ipc/subscription.h"

namespace {

struct Tick {
    std::int64_t seq;
    double       value;
};

}  // namespace

namespace dds_ipc {

template <>
struct Serializer<Tick> {
    static std::string_view type_name() noexcept { return "test::Tick"; }

    static Error serialize(const Tick& v, std::vector<std::byte>& out) {
        out.resize(sizeof(Tick));
        std::memcpy(out.data(), &v, sizeof(Tick));
        return Error::Ok;
    }

    static Error deserialize(std::span<const std::byte> bytes, Tick& out) {
        if (bytes.size() != sizeof(Tick)) return Error::DeserializationFailed;
        std::memcpy(&out, bytes.data(), sizeof(Tick));
        return Error::Ok;
    }
};

}  // namespace dds_ipc

namespace {

std::unique_ptr<dds_ipc::Participant> make_local_participant(const std::string& name) {
    dds_ipc::ParticipantConfig cfg;
    cfg.transport        = dds_ipc::Transport::SharedMemory;
    cfg.domain_id        = 42;
    cfg.participant_name = name;

    std::unique_ptr<dds_ipc::Participant> p;
    EXPECT_EQ(dds_ipc::Participant::create(cfg, p), dds_ipc::Error::Ok);
    return p;
}

}  // namespace

TEST(PubSubTest, RoundTripFifoOrder) {
    using namespace std::chrono_literals;

    auto pub_p = make_local_participant("pubsub_test_pub");
    auto sub_p = make_local_participant("pubsub_test_sub");
    ASSERT_TRUE(pub_p && sub_p);

    constexpr std::size_t kCount = 50;
    constexpr std::string_view kTopic = "test/tick";

    std::mutex             mu;
    std::condition_variable cv;
    std::vector<Tick>      received;
    std::atomic<bool>      done{false};

    dds_ipc::SubscriptionQos sqos;
    sqos.reliability = dds_ipc::Reliability::Reliable;
    sqos.history_depth = static_cast<std::size_t>(kCount * 2);

    std::unique_ptr<dds_ipc::Subscription> sub;
    ASSERT_EQ(sub_p->create_subscription<Tick>(
                  kTopic, sqos, sub_p->default_group(),
                  [&](const Tick& t) {
                      std::lock_guard lk(mu);
                      received.push_back(t);
                      if (received.size() == kCount) {
                          done = true;
                          cv.notify_all();
                      }
                  },
                  sub),
              dds_ipc::Error::Ok);

    dds_ipc::PublisherQos pqos;
    pqos.reliability = dds_ipc::Reliability::Reliable;
    pqos.history_depth = static_cast<std::size_t>(kCount * 2);

    std::unique_ptr<dds_ipc::Publisher<Tick>> pub;
    ASSERT_EQ(pub_p->create_publisher<Tick>(kTopic, pqos, pub), dds_ipc::Error::Ok);

    // Allow discovery to complete.
    std::this_thread::sleep_for(500ms);

    for (std::size_t i = 0; i < kCount; ++i) {
        Tick t{static_cast<std::int64_t>(i), static_cast<double>(i) * 0.5};
        ASSERT_EQ(pub->publish(t), dds_ipc::Error::Ok);
    }

    {
        std::unique_lock lk(mu);
        ASSERT_TRUE(cv.wait_for(lk, 5s, [&] { return done.load(); }))
            << "did not receive all " << kCount << " messages, got " << received.size();
    }

    ASSERT_EQ(received.size(), kCount);
    for (std::size_t i = 0; i < kCount; ++i) {
        EXPECT_EQ(received[i].seq, static_cast<std::int64_t>(i));
        EXPECT_DOUBLE_EQ(received[i].value, static_cast<double>(i) * 0.5);
    }
}

TEST(PubSubTest, SeparateGroupsRunInParallel) {
    using namespace std::chrono_literals;

    auto p = make_local_participant("pubsub_test_groups");
    ASSERT_TRUE(p);

    // Two subscriptions on different groups, each with a slow callback. If
    // they share a group they'd run serially (~400ms total). On separate
    // groups they should overlap and finish in ~200ms each.
    dds_ipc::CallbackGroup* g_a = nullptr;
    dds_ipc::CallbackGroup* g_b = nullptr;
    ASSERT_EQ(p->create_callback_group(g_a), dds_ipc::Error::Ok);
    ASSERT_EQ(p->create_callback_group(g_b), dds_ipc::Error::Ok);

    std::mutex mu;
    std::condition_variable cv;
    std::vector<std::chrono::steady_clock::time_point> a_starts, a_ends;
    std::vector<std::chrono::steady_clock::time_point> b_starts, b_ends;

    auto make_sub = [&](dds_ipc::CallbackGroup* g, std::string_view topic,
                        auto& starts, auto& ends,
                        std::unique_ptr<dds_ipc::Subscription>& out) {
        dds_ipc::SubscriptionQos sqos;
        return p->create_subscription<Tick>(
            topic, sqos, *g,
            [&, &starts = starts, &ends = ends](const Tick&) {
                {
                    std::lock_guard lk(mu);
                    starts.push_back(std::chrono::steady_clock::now());
                }
                std::this_thread::sleep_for(200ms);
                {
                    std::lock_guard lk(mu);
                    ends.push_back(std::chrono::steady_clock::now());
                    cv.notify_all();
                }
            },
            out);
    };

    std::unique_ptr<dds_ipc::Subscription> sub_a, sub_b;
    ASSERT_EQ(make_sub(g_a, "tick/a", a_starts, a_ends, sub_a), dds_ipc::Error::Ok);
    ASSERT_EQ(make_sub(g_b, "tick/b", b_starts, b_ends, sub_b), dds_ipc::Error::Ok);

    dds_ipc::PublisherQos pqos;
    std::unique_ptr<dds_ipc::Publisher<Tick>> pub_a, pub_b;
    ASSERT_EQ(p->create_publisher<Tick>("tick/a", pqos, pub_a), dds_ipc::Error::Ok);
    ASSERT_EQ(p->create_publisher<Tick>("tick/b", pqos, pub_b), dds_ipc::Error::Ok);

    std::this_thread::sleep_for(500ms);

    pub_a->publish({1, 1.0});
    pub_b->publish({1, 1.0});

    {
        std::unique_lock lk(mu);
        ASSERT_TRUE(cv.wait_for(lk, 5s, [&] {
            return a_ends.size() == 1 && b_ends.size() == 1;
        }));
    }

    ASSERT_EQ(a_starts.size(), 1u);
    ASSERT_EQ(b_starts.size(), 1u);

    // The callbacks ran in parallel iff one started before the other ended.
    bool a_started_before_b_ended = a_starts.front() < b_ends.front();
    bool b_started_before_a_ended = b_starts.front() < a_ends.front();
    EXPECT_TRUE(a_started_before_b_ended && b_started_before_a_ended)
        << "callbacks on separate groups should overlap in time";
}

TEST(PubSubTest, TransientLocalLateJoinerReceivesHistory) {
    using namespace std::chrono_literals;

    auto pub_p = make_local_participant("pubsub_test_tl_pub");
    auto sub_p = make_local_participant("pubsub_test_tl_sub");
    ASSERT_TRUE(pub_p && sub_p);

    constexpr std::size_t kCount = 5;
    constexpr std::string_view kTopic = "test/transient_local";

    dds_ipc::PublisherQos pqos;
    pqos.reliability   = dds_ipc::Reliability::Reliable;
    pqos.durability    = dds_ipc::Durability::TransientLocal;
    pqos.history_depth = 16;

    std::unique_ptr<dds_ipc::Publisher<Tick>> pub;
    ASSERT_EQ(pub_p->create_publisher<Tick>(kTopic, pqos, pub), dds_ipc::Error::Ok);

    // Publish before any subscriber exists.
    for (std::size_t i = 0; i < kCount; ++i) {
        ASSERT_EQ(pub->publish(Tick{static_cast<std::int64_t>(i),
                                    static_cast<double>(i)}),
                  dds_ipc::Error::Ok);
    }
    std::this_thread::sleep_for(200ms);

    // Now create the late-joining subscriber with matching QoS.
    std::mutex mu;
    std::condition_variable cv;
    std::vector<Tick> received;

    dds_ipc::SubscriptionQos sqos;
    sqos.reliability   = dds_ipc::Reliability::Reliable;
    sqos.durability    = dds_ipc::Durability::TransientLocal;
    sqos.history_depth = 16;

    std::unique_ptr<dds_ipc::Subscription> sub;
    ASSERT_EQ(sub_p->create_subscription<Tick>(
                  kTopic, sqos, sub_p->default_group(),
                  [&](const Tick& t) {
                      std::lock_guard lk(mu);
                      received.push_back(t);
                      if (received.size() == kCount) cv.notify_all();
                  },
                  sub),
              dds_ipc::Error::Ok);

    {
        std::unique_lock lk(mu);
        bool got_all = cv.wait_for(lk, 5s, [&] { return received.size() == kCount; });
        EXPECT_TRUE(got_all)
            << "late-joiner did not receive transient-local history; got "
            << received.size() << "/" << kCount;
    }

    for (std::size_t i = 0; i < received.size() && i < kCount; ++i) {
        EXPECT_EQ(received[i].seq, static_cast<std::int64_t>(i));
    }
}

TEST(PubSubTest, BestEffortQosRoundTrip) {
    using namespace std::chrono_literals;

    auto pub_p = make_local_participant("pubsub_test_be_pub");
    auto sub_p = make_local_participant("pubsub_test_be_sub");

    std::atomic<int> received{0};

    dds_ipc::SubscriptionQos sqos;
    sqos.reliability = dds_ipc::Reliability::BestEffort;
    sqos.durability  = dds_ipc::Durability::Volatile;

    std::unique_ptr<dds_ipc::Subscription> sub;
    ASSERT_EQ(sub_p->create_subscription<Tick>(
                  "test/best_effort", sqos, sub_p->default_group(),
                  [&](const Tick&) { received.fetch_add(1, std::memory_order_relaxed); },
                  sub),
              dds_ipc::Error::Ok);

    dds_ipc::PublisherQos pqos;
    pqos.reliability = dds_ipc::Reliability::BestEffort;
    pqos.durability  = dds_ipc::Durability::Volatile;

    std::unique_ptr<dds_ipc::Publisher<Tick>> pub;
    ASSERT_EQ(pub_p->create_publisher<Tick>("test/best_effort", pqos, pub),
              dds_ipc::Error::Ok);

    std::this_thread::sleep_for(500ms);

    constexpr int N = 10;
    for (int i = 0; i < N; ++i) ASSERT_EQ(pub->publish(Tick{i, 0}), dds_ipc::Error::Ok);

    // Best-effort: not guaranteed all delivered, but typically all arrive
    // over shared memory with no contention.
    std::this_thread::sleep_for(500ms);
    EXPECT_GT(received.load(), 0);
    EXPECT_LE(received.load(), N);
}
