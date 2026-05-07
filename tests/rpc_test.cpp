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
#include "beams_ipc/qos.h"
#include "beams_ipc/serializer.h"
#include "beams_ipc/service_client.h"
#include "beams_ipc/service_server.h"

namespace {

struct AddReq { std::int32_t a; std::int32_t b; };
struct AddRep { std::int32_t sum; };

}  // namespace

namespace beams_ipc {

template <>
struct Serializer<AddReq> {
    static std::string_view type_name() noexcept { return "test::AddReq"; }
    static Error serialize(const AddReq& v, std::vector<std::byte>& out) {
        out.resize(sizeof(AddReq));
        std::memcpy(out.data(), &v, sizeof(AddReq));
        return Error::Ok;
    }
    static Error deserialize(std::span<const std::byte> b, AddReq& out) {
        if (b.size() != sizeof(AddReq)) return Error::DeserializationFailed;
        std::memcpy(&out, b.data(), sizeof(AddReq));
        return Error::Ok;
    }
};

template <>
struct Serializer<AddRep> {
    static std::string_view type_name() noexcept { return "test::AddRep"; }
    static Error serialize(const AddRep& v, std::vector<std::byte>& out) {
        out.resize(sizeof(AddRep));
        std::memcpy(out.data(), &v, sizeof(AddRep));
        return Error::Ok;
    }
    static Error deserialize(std::span<const std::byte> b, AddRep& out) {
        if (b.size() != sizeof(AddRep)) return Error::DeserializationFailed;
        std::memcpy(&out, b.data(), sizeof(AddRep));
        return Error::Ok;
    }
};

}  // namespace beams_ipc

namespace {

std::unique_ptr<beams_ipc::Participant> make_p(const std::string& name) {
    beams_ipc::ParticipantConfig cfg;
    cfg.transport        = beams_ipc::Transport::SharedMemory;
    cfg.domain_id        = 43;
    cfg.participant_name = name;
    std::unique_ptr<beams_ipc::Participant> p;
    EXPECT_EQ(beams_ipc::Participant::create(cfg, p), beams_ipc::Error::Ok);
    return p;
}

}  // namespace

TEST(RpcTest, SyncCallSucceeds) {
    using namespace std::chrono_literals;
    auto sp = make_p("rpc_test_server_sync");
    auto cp = make_p("rpc_test_client_sync");

    beams_ipc::ServiceQos qos;
    std::unique_ptr<beams_ipc::ServiceServer<AddReq, AddRep>> server;
    auto se1 = sp->create_server<AddReq, AddRep>(
        "test/add", qos, sp->default_group(),
        [](const AddReq& req, AddRep& rep) {
            rep.sum = req.a + req.b;
            return beams_ipc::Error::Ok;
        },
        server);
    ASSERT_EQ(se1, beams_ipc::Error::Ok);

    std::unique_ptr<beams_ipc::ServiceClient<AddReq, AddRep>> client;
    auto ce1 = cp->create_client<AddReq, AddRep>(
        "test/add", qos, cp->default_group(), client);
    ASSERT_EQ(ce1, beams_ipc::Error::Ok);

    std::this_thread::sleep_for(500ms);  // discovery

    AddRep rep{};
    ASSERT_EQ(client->call(AddReq{2, 3}, 2s, rep), beams_ipc::Error::Ok);
    EXPECT_EQ(rep.sum, 5);
}

TEST(RpcTest, SyncCallTimesOut) {
    using namespace std::chrono_literals;
    auto cp = make_p("rpc_test_client_timeout");  // no server in this domain

    beams_ipc::ServiceQos qos;
    std::unique_ptr<beams_ipc::ServiceClient<AddReq, AddRep>> client;
    auto ce_to = cp->create_client<AddReq, AddRep>(
        "test/add_no_server", qos, cp->default_group(), client);
    ASSERT_EQ(ce_to, beams_ipc::Error::Ok);

    AddRep rep{};
    auto t0 = std::chrono::steady_clock::now();
    auto e = client->call(AddReq{1, 1}, 200ms, rep);
    auto dt = std::chrono::steady_clock::now() - t0;

    EXPECT_EQ(e, beams_ipc::Error::Timeout);
    EXPECT_GE(dt, 150ms);
    EXPECT_LT(dt, 1500ms);
}

TEST(RpcTest, AsyncCallback) {
    using namespace std::chrono_literals;
    auto sp = make_p("rpc_test_server_async");
    auto cp = make_p("rpc_test_client_async");

    beams_ipc::ServiceQos qos;
    std::unique_ptr<beams_ipc::ServiceServer<AddReq, AddRep>> server;
    auto se = sp->create_server<AddReq, AddRep>(
        "test/add_async", qos, sp->default_group(),
        [](const AddReq& req, AddRep& rep) {
            rep.sum = req.a + req.b;
            return beams_ipc::Error::Ok;
        },
        server);
    ASSERT_EQ(se, beams_ipc::Error::Ok);

    std::unique_ptr<beams_ipc::ServiceClient<AddReq, AddRep>> client;
    auto ce = cp->create_client<AddReq, AddRep>(
        "test/add_async", qos, cp->default_group(), client);
    ASSERT_EQ(ce, beams_ipc::Error::Ok);

    std::this_thread::sleep_for(500ms);

    std::mutex mu;
    std::condition_variable cv;
    bool done = false;
    AddRep got{};
    beams_ipc::Error got_err = beams_ipc::Error::Internal;

    auto ae = client->call_async(AddReq{10, 20}, 2s,
                                 [&](beams_ipc::Error e, const AddRep* r) {
                                     std::lock_guard lk(mu);
                                     got_err = e;
                                     if (r) got = *r;
                                     done = true;
                                     cv.notify_all();
                                 });
    ASSERT_EQ(ae, beams_ipc::Error::Ok);

    std::unique_lock lk(mu);
    ASSERT_TRUE(cv.wait_for(lk, 3s, [&] { return done; }));
    EXPECT_EQ(got_err, beams_ipc::Error::Ok);
    EXPECT_EQ(got.sum, 30);
}

TEST(RpcTest, MultipleInFlightAsyncMatchByUuid) {
    using namespace std::chrono_literals;
    auto sp = make_p("rpc_test_server_multi");
    auto cp = make_p("rpc_test_client_multi");

    beams_ipc::ServiceQos qos;
    std::unique_ptr<beams_ipc::ServiceServer<AddReq, AddRep>> server;
    auto se = sp->create_server<AddReq, AddRep>(
        "test/add_multi", qos, sp->default_group(),
        [](const AddReq& req, AddRep& rep) {
            // Variable delay so replies don't arrive in order.
            std::this_thread::sleep_for(std::chrono::milliseconds(req.b));
            rep.sum = req.a + req.b;
            return beams_ipc::Error::Ok;
        },
        server);
    ASSERT_EQ(se, beams_ipc::Error::Ok);

    std::unique_ptr<beams_ipc::ServiceClient<AddReq, AddRep>> client;
    auto ce = cp->create_client<AddReq, AddRep>(
        "test/add_multi", qos, cp->default_group(), client);
    ASSERT_EQ(ce, beams_ipc::Error::Ok);

    std::this_thread::sleep_for(500ms);

    std::mutex mu;
    std::condition_variable cv;
    std::vector<std::pair<std::int32_t, std::int32_t>> received;  // (a, sum)
    constexpr int N = 10;

    for (int i = 0; i < N; ++i) {
        AddReq req{i, (N - i) * 10};  // smaller a → larger b → longer delay
        auto ae = client->call_async(req, 5s,
                                     [&, req](beams_ipc::Error e, const AddRep* r) {
                                         ASSERT_EQ(e, beams_ipc::Error::Ok);
                                         ASSERT_NE(r, nullptr);
                                         std::lock_guard lk(mu);
                                         received.emplace_back(req.a, r->sum);
                                         cv.notify_all();
                                     });
        ASSERT_EQ(ae, beams_ipc::Error::Ok);
    }

    std::unique_lock lk(mu);
    ASSERT_TRUE(cv.wait_for(lk, 10s, [&] { return received.size() == N; }));

    // Each received reply must match its request.
    for (auto& [a, sum] : received) {
        EXPECT_EQ(sum, a + (N - a) * 10);
    }
}
