#include <gtest/gtest.h>

#include "db/connection.hpp"
#include "queue/backoff.hpp"
#include "queue/types.hpp"
#include "util/env.hpp"
#include "util/uuid.hpp"

using namespace chronoqueue;

TEST(BackoffTest, ExponentialGrowthAndCap) {
    queue::BackoffConfig cfg{
        std::chrono::milliseconds{200},
        std::chrono::milliseconds{1000},
        std::chrono::milliseconds{0},
    };
    EXPECT_EQ(queue::calculate_backoff_deterministic(0, cfg, 0.0).count(), 200);
    EXPECT_EQ(queue::calculate_backoff_deterministic(1, cfg, 0.0).count(), 400);
    EXPECT_EQ(queue::calculate_backoff_deterministic(2, cfg, 0.0).count(), 800);
    EXPECT_EQ(queue::calculate_backoff_deterministic(3, cfg, 0.0).count(), 1000);
    EXPECT_EQ(queue::calculate_backoff_deterministic(50, cfg, 0.0).count(), 1000);
}

TEST(BackoffTest, AddsClampedJitter) {
    queue::BackoffConfig cfg{
        std::chrono::milliseconds{100},
        std::chrono::milliseconds{5000},
        std::chrono::milliseconds{200},
    };
    EXPECT_EQ(queue::calculate_backoff_deterministic(1, cfg, -0.5).count(), 200);
    EXPECT_EQ(queue::calculate_backoff_deterministic(1, cfg, 0.5).count(), 300);
    EXPECT_EQ(queue::calculate_backoff_deterministic(1, cfg, 1.5).count(), 400);
}

TEST(ValidationTest, NormalizesDefaultsAndRejectsEmptyType) {
    queue::EnqueueRequest bad;
    bad.job_type = "   ";
    EXPECT_THROW(queue::normalize_and_validate(bad), queue::InvalidJobError);

    queue::EnqueueRequest bad_uuid;
    bad_uuid.job_type = "noop";
    bad_uuid.id = "not-a-uuid";
    EXPECT_THROW(queue::normalize_and_validate(bad_uuid), queue::InvalidJobError);

    queue::EnqueueRequest req;
    req.job_type = "  simulate_work ";
    req.idempotency_key = " key-1 ";
    req.payload = nullptr;
    req.max_attempts = 0;

    auto out = queue::normalize_and_validate(req);
    EXPECT_TRUE(util::is_valid_uuid(out.id));
    EXPECT_EQ(out.job_type, "simulate_work");
    EXPECT_EQ(out.idempotency_key, "key-1");
    EXPECT_EQ(out.max_attempts, queue::kDefaultMaxAttempts);
    EXPECT_TRUE(out.payload.is_object());
}

TEST(UtilTest, UuidAndDurationParsing) {
    const std::string id1 = util::generate_uuid_v4();
    const std::string id2 = util::generate_uuid_v4();
    EXPECT_TRUE(util::is_valid_uuid(id1));
    EXPECT_TRUE(util::is_valid_uuid(id2));
    EXPECT_NE(id1, id2);
    EXPECT_EQ(id1[14], '4');

    EXPECT_EQ(util::parse_duration("25ms").count(), 25);
    EXPECT_EQ(util::parse_duration("3s").count(), 3000);
    EXPECT_EQ(util::parse_duration("1.5s").count(), 1500);
    EXPECT_EQ(util::parse_duration("2m").count(), 120000);
    EXPECT_THROW(util::parse_duration("5d"), std::invalid_argument);
}

TEST(UtilTest, PostgresArrayLiteralEscaping) {
    std::vector<std::optional<std::string>> items = {
        std::nullopt,
        R"({"min_ms":20,"msg":"a\b"})",
        "plain",
    };
    const std::string lit = db::PgConn::format_array_literal(items);
    EXPECT_EQ(lit, R"({NULL,"{\"min_ms\":20,\"msg\":\"a\\b\"}","plain"})");
}
