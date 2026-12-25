#include <gtest/gtest.h>

#include <string>
#include <thread>
#include <vector>

#include "metrics/registry.hpp"

using namespace chronoqueue;

TEST(MetricsTest, RendersCountersGaugesAndHistograms) {
    metrics::Registry reg;
    reg.inc_counter("chronoqueue_jobs_enqueued_total", {{"job_type", "noop"}, {"deduplicated", "false"}});
    reg.inc_counter("chronoqueue_jobs_completed_total", {{"job_type", "noop"}}, 3.0);
    reg.inc_counter("chronoqueue_fenced_rejections_total");
    reg.observe_histogram("chronoqueue_enqueue_to_start_seconds", {}, 0.015, {0.01, 0.05, 0.1});
    reg.observe_histogram("chronoqueue_enqueue_to_start_seconds", {}, 0.008, {0.01, 0.05, 0.1});

    queue::QueueStats s;
    s.pending = 12;
    s.running = 4;
    s.completed = 100;
    s.dead_letter = 1;
    s.total_executions = 100;
    s.retried_jobs = 5;
    s.oldest_pending_age_seconds = 1.25;
    reg.update_queue_stats(s);

    const std::string out = reg.render_prometheus();
    EXPECT_NE(out.find("# TYPE chronoqueue_jobs_enqueued_total counter"), std::string::npos);
    EXPECT_NE(out.find("chronoqueue_jobs_completed_total{job_type=\"noop\"} 3"), std::string::npos);
    EXPECT_NE(out.find("chronoqueue_queue_depth{status=\"completed\"} 100"), std::string::npos);
    EXPECT_NE(out.find("chronoqueue_enqueue_to_start_seconds_bucket{le=\"0.01\"} 1"), std::string::npos);
    EXPECT_NE(out.find("chronoqueue_enqueue_to_start_seconds_bucket{le=\"0.05\"} 2"), std::string::npos);
    EXPECT_NE(out.find("chronoqueue_enqueue_to_start_seconds_count 2"), std::string::npos);
}

TEST(MetricsTest, ConcurrentUpdatesAreRaceFree) {
    metrics::Registry reg;
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&reg]() {
            for (int i = 0; i < 500; ++i) {
                reg.inc_counter("chronoqueue_jobs_completed_total", {{"job_type", "noop"}});
                reg.add_gauge("chronoqueue_active_jobs", {}, 1.0);
                reg.add_gauge("chronoqueue_active_jobs", {}, -1.0);
                reg.observe_histogram("chronoqueue_job_duration_seconds", {{"job_type", "noop"}}, 0.02);
            }
        });
    }
    for (auto& t : threads) t.join();

    EXPECT_DOUBLE_EQ(
        reg.get_counter("chronoqueue_jobs_completed_total", {{"job_type", "noop"}}),
        4000.0);
    EXPECT_DOUBLE_EQ(reg.get_gauge("chronoqueue_active_jobs", {}), 0.0);
}
