// Regression guard: the public API of beams_ipc must NOT expose Fast-DDS to
// consumers. This test target links against beams_ipc::beams_ipc and includes
// every public header. Fast-DDS is a PRIVATE dependency of beams_ipc, so its
// include directories should not be reachable from this target.
//
// If anyone accidentally adds `#include <fastdds/...>` to a public header, or
// changes the link visibility from PRIVATE to PUBLIC, the next two checks
// will fail at preprocessing or compile time.

#if __has_include(<fastdds/dds/domain/DomainParticipant.hpp>)
#error "Fast-DDS headers are reachable from a beams_ipc consumer build; the abstraction boundary is leaking."
#endif

#if __has_include(<fastrtps/Domain.h>)
#error "fastrtps headers are reachable from a beams_ipc consumer build; the abstraction boundary is leaking."
#endif

// Now pull in every public header. They must compile cleanly without any
// Fast-DDS headers being available.
#include "beams_ipc/callback_group.h"
#include "beams_ipc/error.h"
#include "beams_ipc/fwd.h"
#include "beams_ipc/participant.h"
#include "beams_ipc/publisher.h"
#include "beams_ipc/qos.h"
#include "beams_ipc/serializer.h"
#include "beams_ipc/service_client.h"
#include "beams_ipc/service_server.h"
#include "beams_ipc/subscription.h"

#include <cstring>
#include <gtest/gtest.h>

namespace {

struct Dummy { int x; };

}  // namespace

namespace beams_ipc {

template <>
struct Serializer<Dummy> {
    static std::string_view type_name() noexcept { return "Dummy"; }
    static Error serialize(const Dummy& v, std::vector<std::byte>& out) {
        out.resize(sizeof(Dummy));
        std::memcpy(out.data(), &v, sizeof(Dummy));
        return Error::Ok;
    }
    static Error deserialize(std::span<const std::byte> b, Dummy& out) {
        if (b.size() != sizeof(Dummy)) return Error::DeserializationFailed;
        std::memcpy(&out, b.data(), sizeof(Dummy));
        return Error::Ok;
    }
};

}  // namespace beams_ipc

// Compile-time witness that template instantiation succeeds without
// Fast-DDS visibility.
static_assert(beams_ipc::Serializable<Dummy>);

TEST(ApiIsolationTest, PublicHeadersCompileWithoutFastDds) {
    // Reaching this point at run time means every public header parsed and
    // template instantiation worked without the Fast-DDS include path. The
    // real assertions are the #error checks above.
    SUCCEED();
}
