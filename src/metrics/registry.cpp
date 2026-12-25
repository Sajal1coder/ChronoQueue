#include "metrics/registry.hpp"

#include <iomanip>
#include <sstream>

namespace chronoqueue::metrics {

const std::vector<double>& Registry::default_latency_buckets() {
    static const std::vector<double> kBuckets = {
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0
    };
    return kBuckets;
}

const std::vector<double>& Registry::default_duration_buckets() {
    static const std::vector<double> kBuckets = {
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0
    };
    return kBuckets;
}

Registry::Registry() {
    meta_["chronoqueue_jobs_enqueued_total"] = {
        "counter", "Total number of jobs accepted by the enqueue API."};
    meta_["chronoqueue_jobs_claimed_total"] = {
        "counter", "Total number of job attempts claimed by workers."};
    meta_["chronoqueue_jobs_completed_total"] = {
        "counter", "Total number of jobs committed as completed."};
    meta_["chronoqueue_jobs_failed_total"] = {
        "counter", "Total number of failed job attempts partitioned by next status."};
    meta_["chronoqueue_lease_heartbeats_total"] = {
        "counter", "Total number of lease heartbeat attempts partitioned by result."};
    meta_["chronoqueue_lease_expirations_total"] = {
        "counter", "Total number of expired leases reaped partitioned by outcome."};
    meta_["chronoqueue_fenced_rejections_total"] = {
        "counter", "Total number of stale worker writes rejected by attempt fencing."};
    meta_["chronoqueue_queue_depth"] = {
        "gauge", "Current number of jobs in each queue state."};
    meta_["chronoqueue_job_executions_total"] = {
        "gauge", "Current row count in the immutable job_executions ledger."};
    meta_["chronoqueue_retried_jobs"] = {
        "gauge", "Current number of jobs with attempt_number > 1."};
    meta_["chronoqueue_oldest_pending_age_seconds"] = {
        "gauge", "Age in seconds of the oldest due pending job."};
    meta_["chronoqueue_active_jobs"] = {
        "gauge", "Current number of jobs actively executing in this worker."};
    meta_["chronoqueue_enqueue_to_start_seconds"] = {
        "histogram", "Latency from job creation to initial worker claim in seconds."};
    meta_["chronoqueue_job_duration_seconds"] = {
        "histogram", "Job handler execution duration in seconds."};
}

void Registry::inc_counter(const std::string& name, const Labels& labels, double delta) {
    if (delta < 0.0) return;
    std::lock_guard lock(mu_);
    counters_[name][labels] += delta;
}

double Registry::get_counter(const std::string& name, const Labels& labels) const {
    std::lock_guard lock(mu_);
    auto fam = counters_.find(name);
    if (fam == counters_.end()) return 0.0;
    auto it = fam->second.find(labels);
    return it == fam->second.end() ? 0.0 : it->second;
}

void Registry::set_gauge(const std::string& name, const Labels& labels, double value) {
    std::lock_guard lock(mu_);
    gauges_[name][labels] = value;
}

void Registry::add_gauge(const std::string& name, const Labels& labels, double delta) {
    std::lock_guard lock(mu_);
    gauges_[name][labels] += delta;
}

double Registry::get_gauge(const std::string& name, const Labels& labels) const {
    std::lock_guard lock(mu_);
    auto fam = gauges_.find(name);
    if (fam == gauges_.end()) return 0.0;
    auto it = fam->second.find(labels);
    return it == fam->second.end() ? 0.0 : it->second;
}

void Registry::observe_histogram(
    const std::string& name,
    const Labels& labels,
    double value,
    const std::vector<double>& bounds) {
    std::lock_guard lock(mu_);
    auto& h = histograms_[name][labels];
    if (h.bounds.empty()) {
        h.bounds = bounds;
        h.buckets.assign(bounds.size(), 0);
    }
    for (size_t i = 0; i < h.bounds.size(); ++i) {
        if (value <= h.bounds[i]) {
            ++h.buckets[i];
        }
    }
    ++h.count;
    h.sum += value;
}

void Registry::update_queue_stats(const queue::QueueStats& s) {
    std::lock_guard lock(mu_);
    auto& depth = gauges_["chronoqueue_queue_depth"];
    depth[{{"status", "pending"}}] = static_cast<double>(s.pending);
    depth[{{"status", "running"}}] = static_cast<double>(s.running);
    depth[{{"status", "completed"}}] = static_cast<double>(s.completed);
    depth[{{"status", "dead_letter"}}] = static_cast<double>(s.dead_letter);
    gauges_["chronoqueue_job_executions_total"][{}] = static_cast<double>(s.total_executions);
    gauges_["chronoqueue_retried_jobs"][{}] = static_cast<double>(s.retried_jobs);
    gauges_["chronoqueue_oldest_pending_age_seconds"][{}] = s.oldest_pending_age_seconds;
}

std::string Registry::escape_label_value(const std::string& v) {
    std::string out;
    out.reserve(v.size());
    for (char c : v) {
        if (c == '\\') out.append("\\\\");
        else if (c == '\n') out.append("\\n");
        else if (c == '"') out.append("\\\"");
        else out.push_back(c);
    }
    return out;
}

std::string Registry::format_labels(const Labels& labels) {
    if (labels.empty()) return {};
    std::string out = "{";
    bool first = true;
    for (const auto& [k, v] : labels) {
        if (!first) out.push_back(',');
        first = false;
        out.append(k);
        out.append("=\"");
        out.append(escape_label_value(v));
        out.push_back('"');
    }
    out.push_back('}');
    return out;
}

std::string Registry::render_prometheus() const {
    std::lock_guard lock(mu_);
    std::ostringstream oss;
    oss << std::setprecision(12);

    auto emit_header = [&](const std::string& name) {
        auto it = meta_.find(name);
        if (it != meta_.end()) {
            oss << "# HELP " << name << ' ' << it->second.help << '\n';
            oss << "# TYPE " << name << ' ' << it->second.type << '\n';
        }
    };

    for (const auto& [name, series] : counters_) {
        emit_header(name);
        for (const auto& [labels, value] : series) {
            oss << name << format_labels(labels) << ' ' << value << '\n';
        }
    }

    for (const auto& [name, series] : gauges_) {
        emit_header(name);
        for (const auto& [labels, value] : series) {
            oss << name << format_labels(labels) << ' ' << value << '\n';
        }
    }

    for (const auto& [name, series] : histograms_) {
        emit_header(name);
        for (const auto& [labels, h] : series) {
            for (size_t i = 0; i < h.bounds.size(); ++i) {
                Labels b = labels;
                std::ostringstream le;
                le << h.bounds[i];
                b["le"] = le.str();
                oss << name << "_bucket" << format_labels(b) << ' ' << h.buckets[i] << '\n';
            }
            Labels inf = labels;
            inf["le"] = "+Inf";
            oss << name << "_bucket" << format_labels(inf) << ' ' << h.count << '\n';
            oss << name << "_sum" << format_labels(labels) << ' ' << h.sum << '\n';
            oss << name << "_count" << format_labels(labels) << ' ' << h.count << '\n';
        }
    }

    return oss.str();
}

}  // namespace chronoqueue::metrics
