#include <cstring>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "beams_ipc/error.h"
#include "beams_ipc/serializer.h"

namespace {

struct Point {
    double x;
    double y;
};

}  // namespace

namespace beams_ipc {

template <>
struct Serializer<Point> {
    static std::string_view type_name() noexcept { return "test::Point"; }

    static Error serialize(const Point& v, std::vector<std::byte>& out) {
        out.resize(sizeof(Point));
        std::memcpy(out.data(), &v, sizeof(Point));
        return Error::Ok;
    }

    static Error deserialize(std::span<const std::byte> bytes, Point& out) {
        if (bytes.size() != sizeof(Point)) return Error::DeserializationFailed;
        std::memcpy(&out, bytes.data(), sizeof(Point));
        return Error::Ok;
    }
};

}  // namespace beams_ipc

struct NotSerializable {
    int unused;
};

static_assert(beams_ipc::Serializable<Point>,
              "Point must satisfy Serializable when Serializer<Point> is provided");
static_assert(!beams_ipc::Serializable<NotSerializable>,
              "NotSerializable must NOT satisfy Serializable without a specialization");

TEST(SerializerTest, RoundTrip) {
    Point in{1.5, -2.25};
    std::vector<std::byte> buf;
    ASSERT_EQ(beams_ipc::Serializer<Point>::serialize(in, buf), beams_ipc::Error::Ok);
    ASSERT_EQ(buf.size(), sizeof(Point));

    Point out{};
    ASSERT_EQ(beams_ipc::Serializer<Point>::deserialize(buf, out), beams_ipc::Error::Ok);
    EXPECT_DOUBLE_EQ(out.x, in.x);
    EXPECT_DOUBLE_EQ(out.y, in.y);
}

TEST(SerializerTest, DeserializeRejectsWrongSize) {
    std::vector<std::byte> bad(sizeof(Point) - 1, std::byte{0});
    Point out{};
    EXPECT_EQ(beams_ipc::Serializer<Point>::deserialize(bad, out),
              beams_ipc::Error::DeserializationFailed);
}

TEST(SerializerTest, ErrorMessages) {
    EXPECT_EQ(beams_ipc::error_message(beams_ipc::Error::Ok), "ok");
    EXPECT_EQ(beams_ipc::error_message(beams_ipc::Error::Timeout), "timeout");
}

TEST(SerializerTest, TypeName) {
    EXPECT_EQ(beams_ipc::Serializer<Point>::type_name(), "test::Point");
}
