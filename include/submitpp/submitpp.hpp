#pragma once

#include "submitpp/task.hpp"
#include <algorithm>
#include <chrono>
#include <iterator>
#include <memory>
#include <ranges>
#include <thread>
#include <vector>

namespace submitpp {
std::string_view to_string(State state) noexcept;
bool terminal(State state) noexcept;

enum class SubmissionState { planned, submitting, not_submitted, rejected, unknown, submitted };
struct SubmissionRecord {
    Submission submission;
    SubmissionState state;
    std::string task_name;
    std::uint32_t task_version;
};
struct SubmissionGroup {
    std::string group_id, task_name;
    std::uint32_t task_version;
    std::size_t total_count;
    std::vector<SubmissionRecord> records;
    bool complete() const noexcept;
    bool ambiguous() const noexcept;
    std::vector<Submission> confirmed_submissions() const;
};
SubmissionRecord inspect_submission(const std::filesystem::path& directory);
SubmissionGroup inspect_group(const std::filesystem::path& directory);

enum class SubmissionOutcome { not_submitted, rejected, unknown, accepted };
enum class SubmissionStage { preparation, encoding, dispatch, registration };
struct SubmissionError : Error {
    std::vector<Submission> submitted;
    std::filesystem::path directory, group_directory;
    std::size_t failed_array_index;
    SubmissionOutcome outcome;
    SubmissionStage stage;
    bool ambiguous;
    SubmissionError(std::string message, std::vector<Submission> known,
                    std::filesystem::path dir, std::filesystem::path group, std::size_t index,
                    SubmissionOutcome result, SubmissionStage phase)
        : Error(std::move(message)), submitted(std::move(known)), directory(std::move(dir)),
          group_directory(std::move(group)), failed_array_index(index), outcome(result), stage(phase),
          ambiguous(result == SubmissionOutcome::unknown) {}
};
enum class CancelResult { requested, already_finished };
struct CancellationFailure { Submission submission; std::string message; };
struct CancellationReport {
    std::vector<Submission> requested, already_finished;
    std::vector<CancellationFailure> failures;
};

namespace detail { class Transport; class Run; }
using TransportPtr = std::shared_ptr<detail::Transport>;
TransportPtr cli(std::filesystem::path command_directory = {});
TransportPtr native();
TransportPtr native(const std::filesystem::path& library);
// Checks the runtime ABI and symbols without initializing Slurm or contacting a controller.
bool native_available(const std::filesystem::path& library = {}) noexcept;

struct SubmissionInfo {
    std::string group_id;
    std::filesystem::path group_directory;
    std::size_t total_count;
    // Only single jobs have a single execution identity at this level.
    std::string execution_id;
    std::filesystem::path directory;
};

struct SlurmOptions {
    std::filesystem::path folder = "submitpp-jobs";
    std::string partition;
    std::uint16_t cpus_per_task = 1;
    std::uint64_t memory_mb = 0;
    std::chrono::minutes time_limit{60};
    std::string account{};
    std::string qos{};
    std::filesystem::path executable{};
    TransportPtr transport = cli();
    std::chrono::milliseconds poll_interval{3000};
    std::chrono::milliseconds result_grace{10000};
    std::chrono::milliseconds unknown_grace{120000};
    // Unconfirmed accounting-only observations default to the same duration.
    std::optional<std::chrono::milliseconds> accounting_grace{};
    std::function<void(const SubmissionInfo&)> on_prepared{};
};
struct ArrayOptions {
    std::size_t maximum_elements = 1000;
    std::size_t parallelism = 0; // per physical array
};

namespace detail {
using Runs = std::vector<std::shared_ptr<Run>>;
const Submission& record(const std::shared_ptr<Run>&);
struct JobHandle {
    std::shared_ptr<Run> run;
    std::size_t index;
    std::string id() const;
    JobStatus status(bool refresh) const;
    bool wait(std::optional<std::chrono::milliseconds>) const;
    CancelResult cancel() const;
    Json read_result() const;
};
std::vector<State> snapshot(const Runs&);
std::vector<JobStatus> statuses(const Runs&, bool force);
bool wait_all(const Runs&, std::optional<std::chrono::milliseconds>);
CancellationReport cancel_all(const Runs&);
std::vector<State> wait_any(const Runs&, const std::vector<bool>& seen, std::size_t& cursor,
                            std::optional<std::chrono::milliseconds>);
} // namespace detail

template<class R> class JobArray;
template<class R> class CompletedJobs;

template<class R> class Job {
    friend class Slurm;
    friend class JobArray<R>;
    detail::JobHandle handle_;
    Job(std::shared_ptr<detail::Run> run, std::size_t i) noexcept : handle_{std::move(run),i} {}
    const Submission& record() const noexcept { return detail::record(handle_.run); }
public:
    Submission submission() const { return record(); }
    std::string id() const { return handle_.id(); }
    std::size_t index() const noexcept { return handle_.index; }
    std::size_t input_index() const noexcept { return record().input_offset + index(); }
    const std::string& submission_id() const noexcept { return record().id; }
    const std::string& execution_id() const noexcept { return record().execution_id; }
    const std::string& group_id() const noexcept { return record().group_id; }
    bool is_array() const noexcept { return record().is_array; }
    const std::filesystem::path& directory() const noexcept { return record().directory; }
    std::filesystem::path stdout_path() const { return directory()/"logs"/(std::to_string(index())+".out"); }
    std::filesystem::path stderr_path() const { return directory()/"logs"/(std::to_string(index())+".err"); }
    JobStatus status() const { return handle_.status(false); }
    JobStatus refresh() const { return handle_.status(true); }
    State state() const { return status().state; }
    bool done() const { return terminal(state()); }
    void wait() const { handle_.wait(std::nullopt); }
    bool wait_for(std::chrono::milliseconds timeout) const { return handle_.wait(timeout); }
    CancelResult cancel() const { return handle_.cancel(); }
    R result() const {
        auto data = handle_.read_result();
        if constexpr (!std::is_void_v<R>) return detail::decode<R>(data);
    }
};

template<class R> class JobArray {
    friend class Slurm;
    friend class CompletedJobs<R>;
    detail::Runs runs_; // always whole physical submissions, ordered by input_offset
    std::vector<Job<R>> jobs_;
    explicit JobArray(std::size_t capacity) { jobs_.reserve(capacity); }
    void attach(detail::Runs runs) noexcept {
        runs_ = std::move(runs);
        // Both constructors reserve the entire handle vector before attaching runs.
        for (const auto& run : runs_)
            for (std::size_t i=0; i<detail::record(run).count; ++i) jobs_.push_back(Job<R>(run,i));
    }
    explicit JobArray(detail::Runs runs) {
        std::size_t count = 0;
        for (const auto& run : runs) count += detail::record(run).count;
        jobs_.reserve(count);
        attach(std::move(runs));
    }
public:
    auto begin() const { return jobs_.begin(); }
    auto end() const { return jobs_.end(); }
    auto size() const { return jobs_.size(); }
    bool empty() const { return jobs_.empty(); }
    const Job<R>& operator[](std::size_t i) const { return jobs_.at(i); }
    std::vector<Submission> submissions() const {
        std::vector<Submission> out;
        for (const auto& run : runs_) out.push_back(detail::record(run));
        return out;
    }
    std::string group_id() const { return empty() ? std::string{} : jobs_.front().group_id(); }
    std::filesystem::path group_directory() const {
        if (group_id().empty()) return {};
        return jobs_.front().directory().parent_path()/"groups"/group_id();
    }
    std::vector<State> states() const { return detail::snapshot(runs_); }
    std::vector<JobStatus> statuses() const { return detail::statuses(runs_,false); }
    std::vector<JobStatus> refresh() const { return detail::statuses(runs_,true); }
    bool done() const { return std::ranges::all_of(states(),terminal); }
    void wait() const { detail::wait_all(runs_,std::nullopt); }
    bool wait_for(std::chrono::milliseconds timeout) const { return detail::wait_all(runs_,timeout); }
    CancellationReport cancel() const { return detail::cancel_all(runs_); }
    auto results() const {
        if constexpr (std::is_void_v<R>) {
            for (const auto& job : jobs_) job.result();
        } else {
            std::vector<R> out;
            out.reserve(size());
            for (const auto& job : jobs_) out.push_back(job.result());
            return out;
        }
    }
};

// References remain valid while the range exists. A polling error never consumes an unseen job.
template<class R> class CompletedJobs {
    JobArray<R> jobs_;
    std::vector<bool> seen_;
    std::vector<std::size_t> ready_;
    std::size_t remaining_, cursor_ = 0;
    std::optional<std::size_t> take(std::optional<std::chrono::milliseconds> timeout) {
        if (empty()) return std::nullopt;
        if (ready_.empty()) {
            auto states = detail::wait_any(jobs_.runs_,seen_,cursor_,timeout);
            if (states.empty()) return std::nullopt;
            for (std::size_t i=states.size(); i-- > 0;) {
                if (seen_[i] || !terminal(states[i])) continue;
                ready_.push_back(i);
                seen_[i] = true;
            }
        }
        auto index = ready_.back();
        ready_.pop_back();
        --remaining_;
        return index;
    }
public:
    explicit CompletedJobs(const JobArray<R>& jobs) : jobs_(jobs), seen_(jobs.size()), remaining_(jobs.size()) {
        ready_.reserve(remaining_);
    }
    std::size_t remaining() const noexcept { return remaining_; }
    bool empty() const noexcept { return remaining_==0; }
    std::optional<Job<R>> next_for(std::chrono::milliseconds timeout) {
        auto index = take(timeout);
        if (!index) return std::nullopt;
        return jobs_[*index];
    }
    struct Iterator {
        using value_type = Job<R>;
        using difference_type = std::ptrdiff_t;
        using iterator_concept = std::input_iterator_tag;
        CompletedJobs* owner = nullptr;
        std::optional<std::size_t> index;
        bool operator==(std::default_sentinel_t) const { return !index; }
        const Job<R>& operator*() const { return owner->jobs_[*index]; }
        Iterator& operator++() { index = owner->take(std::nullopt); return *this; }
        void operator++(int) { ++*this; }
    };
    Iterator begin() { return {this,take(std::nullopt)}; }
    auto end() const { return std::default_sentinel; }
};
template<class R> auto as_completed(const JobArray<R>& jobs) { return CompletedJobs<R>(jobs); }

class Slurm {
    using Path = std::filesystem::path;
public:
    explicit Slurm(SlurmOptions options = {});
    const SlurmOptions& options() const noexcept { return options_; }
    template<auto F, class... A>
    auto submit(Task<F> task, A&&... args) const {
        typename Task<F>::Args values(std::forward<A>(args)...);
        auto runs = launch(task.key(),1,false,{},[&](std::size_t) { return detail::encode_args(values); });
        return Job<typename Task<F>::Result>(runs.front(),0);
    }
    template<auto F, class Inputs>
        requires std::ranges::sized_range<const Inputs> && std::ranges::forward_range<const Inputs>
    auto map_array(Task<F> task, const Inputs& inputs, ArrayOptions options = {}) const {
        using Args = typename Task<F>::Args;
        auto it = std::ranges::begin(inputs);
        const auto count = std::ranges::size(inputs);
        JobArray<typename Task<F>::Result> jobs(count);
        jobs.attach(launch(task.key(),count,true,options,
                           [&](std::size_t) { return detail::encode_args(Args(*it++)); }));
        return jobs;
    }
    template<auto F> auto restore(Task<F> task, const Path& dir, std::size_t index = 0) const {
        return Job<typename Task<F>::Result>(open(task.key(),dir,index),index);
    }
    template<auto F> auto restore(Task<F> task, const Submission& s, std::size_t index = 0) const {
        return Job<typename Task<F>::Result>(open(task.key(),s.directory,index,&s),index);
    }
    template<auto F> auto restore_array(Task<F> task, const Path& dir) const {
        return JobArray<typename Task<F>::Result>({open(task.key(),dir,0,nullptr,true)});
    }
    template<auto F> auto restore_array(Task<F> task, std::vector<Submission> parts) const {
        return JobArray<typename Task<F>::Result>(open_parts(task.key(),std::move(parts)));
    }
    template<auto F> auto restore_group(Task<F> task, const Path& dir) const {
        return JobArray<typename Task<F>::Result>(open_group(task.key(),dir));
    }
private:
    SlurmOptions options_;
    detail::Runs launch(const detail::Key&,std::size_t,bool,ArrayOptions,
                        const std::function<detail::Json(std::size_t)>&) const;
    std::shared_ptr<detail::Run> open(const detail::Key&,const Path&,std::size_t,
                                      const Submission* = nullptr,bool array = false,bool from_group = false) const;
    detail::Runs open_parts(const detail::Key&,std::vector<Submission>) const;
    detail::Runs open_group(const detail::Key&,const Path&) const;
};
} // namespace submitpp
