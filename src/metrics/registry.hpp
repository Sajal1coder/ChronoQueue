#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "queue/types.hpp"

namespace chronoqueue::metrics {

// Thread-safe Prometheus registry emitting Prometheus text exposition format 0.0.4.
class Registry {
public:
    using Labels = std::map<std::string, std::string>;

    struct HistogramData {
        std::vector<double> bounds;
        std::vector<uint64_t> buckets;  // len == bounds.size() (+Inf emitted from count)
        uint64_t count = 0;
        double sum = 0.0;
    };

    Registry();

    void inc_counter(const std::string& name, const Labels& labels = {}, double delta = 1.0);
    double get_counter(const std::string& name, const Labels& labels = {}) const;

    void set_gauge(const std::string& name, const Labels& labels, double value);
    void add_gauge(const std::string& name, const Labels& labels, double delta);
    double get_gauge(const std::string& name, const Labels& labels = {}) const;

    void observe_histogram(
        const std::string& name,
        const Labels& labels,
        double value,
        const std::vector<double>& bounds = default_latency_buckets());

    void update_queue_stats(const queue::QueueStats& s);

    std::string render_prometheus() const;

    static const std::vector<double>& default_latency_buckets();
    static const std::vector<double>& default_duration_buckets();

private:
    struct MetricFamilyMeta {
        std::string type;  // "counter", "gauge", "histogram"
        std::string help;
    };

    static std::string make_key(const std::string& name, const Labels& labels);
    static std::string format_labels(const Labels& labels);
    static std::string escape_label_value(const std::string& v);

    mutable std::mutex mu_;
    std::map<std::string, MetricFamilyMeta> meta_;
    std::map<std::string, std::map<Labels, double>> counters_;
    std::map<std::string, std::map<Labels, double>> gauges_;
    std::map<std::string, std::map<Labels, HistogramData>> histograms_;
};

}  // namespace chronoqueue::metrics
