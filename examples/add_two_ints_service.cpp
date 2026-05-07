// Single binary that acts as either an Add server or a one-shot client.
//
//   ./add_two_ints_service server                  # listens for requests
//   ./add_two_ints_service client 7 35             # one call, prints sum
//
// Both processes use the same domain ID and shared-memory transport.

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "beams_ipc/error.h"
#include "beams_ipc/participant.h"
#include "beams_ipc/qos.h"
#include "beams_ipc/serializer.h"
#include "beams_ipc/service_client.h"
#include "beams_ipc/service_server.h"

namespace {

struct AddReq { std::int64_t a; std::int64_t b; };
struct AddRep { std::int64_t sum; };

}  // namespace

namespace beams_ipc {

template <>
struct Serializer<AddReq> {
    static std::string_view type_name() noexcept { return "AddReq"; }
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
    static std::string_view type_name() noexcept { return "AddRep"; }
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

std::atomic<bool> g_running{true};
void on_signal(int) { g_running = false; }

constexpr std::string_view kService  = "add_two_ints";
constexpr std::uint32_t    kDomainId = 23;

int run_server() {
    beams_ipc::ParticipantConfig cfg;
    cfg.domain_id        = kDomainId;
    cfg.transport        = beams_ipc::Transport::SharedMemory;
    cfg.participant_name = "add_server";

    std::unique_ptr<beams_ipc::Participant> p;
    if (auto e = beams_ipc::Participant::create(cfg, p); e != beams_ipc::Error::Ok) {
        std::cerr << "create participant: " << beams_ipc::error_message(e) << "\n";
        return 1;
    }

    beams_ipc::ServiceQos qos;
    std::unique_ptr<beams_ipc::ServiceServer<AddReq, AddRep>> server;
    auto e = p->create_server<AddReq, AddRep>(
        kService, qos, p->default_group(),
        [](const AddReq& req, AddRep& rep) {
            rep.sum = req.a + req.b;
            std::cout << "server: " << req.a << " + " << req.b << " = " << rep.sum << "\n";
            return beams_ipc::Error::Ok;
        },
        server);
    if (e != beams_ipc::Error::Ok) {
        std::cerr << "create server: " << beams_ipc::error_message(e) << "\n";
        return 1;
    }

    std::cout << "server: ready on service '" << kService << "' (Ctrl-C to exit)\n";
    while (g_running) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    return 0;
}

int run_client(std::int64_t a, std::int64_t b) {
    beams_ipc::ParticipantConfig cfg;
    cfg.domain_id        = kDomainId;
    cfg.transport        = beams_ipc::Transport::SharedMemory;
    cfg.participant_name = "add_client";

    std::unique_ptr<beams_ipc::Participant> p;
    if (auto e = beams_ipc::Participant::create(cfg, p); e != beams_ipc::Error::Ok) {
        std::cerr << "create participant: " << beams_ipc::error_message(e) << "\n";
        return 1;
    }

    beams_ipc::ServiceQos qos;
    std::unique_ptr<beams_ipc::ServiceClient<AddReq, AddRep>> client;
    auto ce = p->create_client<AddReq, AddRep>(kService, qos, p->default_group(), client);
    if (ce != beams_ipc::Error::Ok) {
        std::cerr << "create client: " << beams_ipc::error_message(ce) << "\n";
        return 1;
    }

    // Give discovery a moment to match writers and readers.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    AddRep rep{};
    auto re = client->call(AddReq{a, b}, std::chrono::seconds(2), rep);
    if (re != beams_ipc::Error::Ok) {
        std::cerr << "call: " << beams_ipc::error_message(re) << "\n";
        return 1;
    }
    std::cout << a << " + " << b << " = " << rep.sum << "\n";
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    if (argc < 2) {
        std::cerr << "usage: " << argv[0] << " server | client <a> <b>\n";
        return 2;
    }
    std::string_view mode(argv[1]);
    if (mode == "server") return run_server();
    if (mode == "client" && argc >= 4) {
        return run_client(std::stoll(argv[2]), std::stoll(argv[3]));
    }
    std::cerr << "usage: " << argv[0] << " server | client <a> <b>\n";
    return 2;
}
