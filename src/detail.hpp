#pragma once
#include <submitpp/submitpp.hpp>
#include <charconv>
#include <mutex>
#include <span>

namespace submitpp::detail {
namespace fs = std::filesystem;
using Bytes = std::vector<std::uint8_t>;
using Clock = std::chrono::steady_clock;
struct QueryScope {
    bool strict = false;
    std::optional<std::size_t> target;
    bool includes(std::size_t i) const { return !target || *target==i; }
};
// The controller can supply useful sibling rows even for a targeted request.
// Defer conflicts until validation so unrelated rows never block a single job.
struct Snapshot {
    explicit Snapshot(std::size_t count) : rows(count), conflicts(count) {}
    std::vector<JobStatus> rows;
    std::vector<bool> conflicts;
    void merge(std::size_t i, const JobStatus& status);
    bool needs_history(QueryScope scope) const;
};
struct Manifest {
    Key task;
    std::string uuid;
    std::size_t count;
    bool array;
    std::string group;
    std::size_t offset;
    std::string name() const { return "spp-" + uuid; }
};
struct Request {
    const SlurmOptions& options;
    const Manifest& manifest;
    fs::path dir;
    std::string script, array, out, err;
    std::size_t parallelism;
};
struct NotSubmitted : Error { using Error::Error; };
struct Rejected : Error { using Error::Error; };
struct ResultPending : ProtocolError { using ProtocolError::ProtocolError; };
struct Transport {
    virtual ~Transport() = default;
    virtual std::string submit(const Request&) = 0;
    virtual Snapshot query(const std::string& id, const Manifest&, QueryScope) = 0;
    virtual void cancel(const std::string& id) = 0;
};
class Run {
public:
    Run(const SlurmOptions& options, Manifest manifest, Submission submission)
        : transport(options.transport), poll_interval(options.poll_interval), result_grace(options.result_grace),
          unknown_grace(options.unknown_grace), accounting_grace(options.accounting_grace.value_or(options.unknown_grace)),
          manifest(std::move(manifest)), submission(std::move(submission)),
          states_(this->manifest.count), missing_(this->manifest.count),
          accounting_only_(this->manifest.count), refresh_(this->manifest.count) {}
    const TransportPtr transport;
    const std::chrono::milliseconds poll_interval, result_grace, unknown_grace, accounting_grace;
    const Manifest manifest;
    const Submission submission;
    JobStatus status(std::size_t i, bool force);
    void append_states(std::vector<State>& out);
    void append_statuses(std::vector<JobStatus>& out, bool force);
    bool poll_until(Clock::time_point deadline, std::optional<std::size_t> index = {}, std::span<State> out = {});
    bool cancel(std::optional<std::size_t> index);
    void verify();
    Clock::time_point next_poll(std::optional<std::size_t> index = {});
private:
    std::mutex mutex_;
    std::vector<JobStatus> states_;
    std::vector<std::optional<Clock::time_point>> missing_, accounting_only_;
    std::vector<Clock::time_point> refresh_;
    bool finished_ = false;
    Snapshot query(QueryScope scope = {});
    void refresh_if_due(std::optional<std::size_t> index = {});
    void update(Snapshot next, std::optional<std::size_t> target = {});
    Clock::time_point confirmation_deadline(std::size_t i) const;
    void check_unknown(std::size_t i) const;
};
inline std::size_t number(std::string_view s) {
    std::size_t n{};
    auto [end, ec] = std::from_chars(s.data(), s.data()+s.size(), n);
    if (ec != std::errc{} || end != s.data()+s.size()) throw ProtocolError("Invalid number: " + std::string(s));
    return n;
}
inline bool valid_uuid(std::string_view s) {
    return s.size()==32 && s.find_first_not_of("0123456789abcdef")==s.npos;
}
inline std::size_t unsigned_field(const Json& j, const char* key) {
    const auto& value = j.at(key);
    if (!value.is_number_unsigned()) throw ProtocolError(std::string("Expected unsigned field: ")+key);
    return value.get<std::size_t>();
}
std::string unique_id();
void publish(const fs::path& path, std::string_view data);
Json read_json(const fs::path& path);
Manifest load_manifest(const fs::path& dir);
void prepare(const Request&, const std::function<Json(std::size_t)>& encode);
Json load_result(const fs::path& dir, const Manifest&, std::size_t index, const std::string& id);
JobStatus classify(std::string raw, StatusSource source);
void assign_states(Snapshot& states, std::string_view indexes, const JobStatus& status,
                   QueryScope scope, bool identity_matches=true);
} // namespace submitpp::detail
