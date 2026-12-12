#pragma once

#include <nlohmann/json.hpp>
#include <cstdint>
#include <functional>
#include <filesystem>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>

namespace submitpp {
class Slurm;

struct Error : std::runtime_error { using std::runtime_error::runtime_error; };
struct ConfigurationError : Error { using Error::Error; };
struct ProtocolError : Error { using Error::Error; };
class RemoteTaskError : public Error {
public:
    explicit RemoteTaskError(std::string message) : Error(message), message_(std::move(message)) {}
    RemoteTaskError(std::string id, std::filesystem::path dir, std::string message)
        : Error(id+": "+message), id_(std::move(id)), message_(std::move(message)), dir_(std::move(dir)) {}
    const std::string& job_id() const noexcept { return id_; }
    const std::filesystem::path& directory() const noexcept { return dir_; }
    const std::string& remote_message() const noexcept { return message_; }
private:
    std::string id_, message_;
    std::filesystem::path dir_;
};

enum class State { unknown, pending, running, completing, completed, failed,
                   canceled, timeout, node_failure, out_of_memory, preempted };
enum class StatusSource { unknown, controller, accounting };
struct JobStatus {
    State state = State::unknown;
    std::string raw_state;
    std::optional<int> exit_code, signal;
    std::string reason;
    StatusSource source = StatusSource::unknown;
};

struct Submission {
    std::string id;
    std::filesystem::path directory;
    std::size_t count = 0, input_offset = 0;
    std::string execution_id;
    bool is_array = false;
    std::string group_id;
    bool operator==(const Submission&) const = default;
};

class QueryError : public Error {
public:
    explicit QueryError(std::string message, Submission submission = {})
        : Error(message), submission_(std::move(submission)) {}
    const Submission& submission() const noexcept { return submission_; }
private:
    Submission submission_;
};
class UnknownJobState : public Error {
public:
    explicit UnknownJobState(std::string message, std::string id = {}, std::filesystem::path dir = {},
                             std::size_t input = 0, JobStatus status = {})
        : Error(message), id_(std::move(id)), dir_(std::move(dir)), input_(input), status_(std::move(status)) {}
    const std::string& job_id() const noexcept { return id_; }
    const std::filesystem::path& directory() const noexcept { return dir_; }
    std::size_t input_index() const noexcept { return input_; }
    const JobStatus& last_status() const noexcept { return status_; }
private:
    std::string id_;
    std::filesystem::path dir_;
    std::size_t input_;
    JobStatus status_;
};
class CancellationError : public Error {
public:
    explicit CancellationError(std::string message, Submission submission = {}, std::string id = {})
        : Error(message), submission_(std::move(submission)), id_(std::move(id)) {}
    const Submission& submission() const noexcept { return submission_; }
    const std::string& job_id() const noexcept { return id_; }
    const std::filesystem::path& directory() const noexcept { return submission_.directory; }
private:
    Submission submission_;
    std::string id_;
};

class JobExecutionError : public Error {
public:
    JobExecutionError(std::string message, std::string id, State state, std::filesystem::path directory)
        : Error(std::move(message)), id_(std::move(id)), state_(state), directory_(std::move(directory)) {}
    const std::string& job_id() const noexcept { return id_; }
    State state() const noexcept { return state_; }
    const std::filesystem::path& directory() const noexcept { return directory_; }
private:
    std::string id_;
    State state_;
    std::filesystem::path directory_;
};
struct JobCanceled : JobExecutionError { using JobExecutionError::JobExecutionError; };
struct JobTimeout : JobExecutionError { using JobExecutionError::JobExecutionError; };
struct NodeFailure : JobExecutionError { using JobExecutionError::JobExecutionError; };
struct OutOfMemory : JobExecutionError { using JobExecutionError::JobExecutionError; };
struct JobPreempted : JobExecutionError { using JobExecutionError::JobExecutionError; };

struct WorkerEnvironment {
    std::string execution_id;
    std::filesystem::path directory;
    std::optional<std::string> job_id, array_job_id;
    std::optional<std::size_t> array_index, cpus_per_task;
    std::size_t input_index = 0;
    bool replay = false;
    std::string group_id, task_name;
    std::uint32_t task_version = 0;
    std::size_t input_offset = 0, submission_count = 0;
};
WorkerEnvironment worker_environment();

namespace detail {
using Json = nlohmann::json;
struct Registry;
template<class S> concept TemporaryString =
    std::is_same_v<std::remove_cvref_t<S>,std::string> && !std::is_lvalue_reference_v<S>;
struct Key {
    std::string name;
    std::uint32_t version;
    bool operator==(const Key&) const = default;
};

template<class T> inline constexpr bool borrowed_view = false;
template<class C, class Traits> inline constexpr bool borrowed_view<std::basic_string_view<C,Traits>> = true;
template<class T, std::size_t N> inline constexpr bool borrowed_view<std::span<T,N>> = true;
template<class T> inline constexpr bool remote_value = !std::is_pointer_v<T> && !borrowed_view<T>;

template<class T> struct Signature;
template<class R, class... A> struct Signature<R(*)(A...)> {
    static_assert(!std::is_reference_v<R> && remote_value<std::remove_cv_t<R>>,
                  "Remote results must own their data");
    static_assert(((remote_value<std::remove_cvref_t<A>> && !std::is_rvalue_reference_v<A> &&
                    (!std::is_lvalue_reference_v<A> || std::is_const_v<std::remove_reference_t<A>>)) && ...),
                  "Use value arguments or const references");
    using Args = std::tuple<std::remove_cvref_t<A>...>;
    using Result = R;
};
template<class R, class... A> struct Signature<R(*)(A...) noexcept> : Signature<R(*)(A...)> {};

template<class... Ts> Json encode_args(const std::tuple<Ts...>& values) {
    auto out = Json::array();
    std::apply([&](const auto&... args) { (out.push_back(Json(args)), ...); }, values);
    return out;
}

template<class T> T decode(const Json& data) {
    try { return data.get<T>(); }
    catch (const std::exception& e) { throw ProtocolError(std::string("Cannot decode value: ") + e.what()); }
}
} // namespace detail

// The name and version, never a function address, identify a task on disk.
template<auto Function>
struct Task : detail::Signature<decltype(+Function)> {
    using Traits = detail::Signature<decltype(+Function)>;
    using typename Traits::Args;
    using typename Traits::Result;
    std::string_view name;
    std::uint32_t version;
    constexpr Task(std::string_view name, std::uint32_t version = 1) : name(name), version(version) {}
    template<detail::TemporaryString S> Task(S&&, std::uint32_t = 1) = delete;
private:
    friend class Slurm;
    friend struct detail::Registry;
    detail::Key key() const { return {std::string(name), version}; }

    static detail::Json invoke(const detail::Json& encoded) {
        if (!encoded.is_array() || encoded.size() != std::tuple_size_v<Args>)
            throw ProtocolError("Argument count mismatch");
        auto args = detail::decode<Args>(encoded);
        auto call = [&]() -> Result {
            try { return std::apply(Function, std::move(args)); }
            catch (const std::exception& e) { throw RemoteTaskError(e.what()); }
            catch (...) { throw RemoteTaskError("Non-standard exception"); }
        };
        if constexpr (std::is_void_v<Result>) { call(); return nullptr; }
        else return detail::Json(call());
    }
};

template<auto Function>
constexpr auto task(std::string_view name, std::uint32_t version = 1) {
    return Task<Function>{name, version};
}

template<auto Function, detail::TemporaryString S>
Task<Function> task(S&&, std::uint32_t = 1) = delete;

namespace detail {
struct Entry {
    Key key;
    Json (*invoke)(const Json&);
};
struct Registry {
    template<auto F> static Entry entry(Task<F> t) { return {t.key(), &Task<F>::invoke}; }
};
int worker_main(int argc, char** argv, std::initializer_list<Entry> entries) noexcept;
} // namespace detail

inline bool is_worker(int argc, char** argv) noexcept {
    return argc > 1 && (std::string_view(argv[1]) == "--submitpp-worker" ||
                        std::string_view(argv[1]) == "--submitpp-replay");
}

template<auto... F>
int run_worker(int argc, char** argv, Task<F>... tasks) {
    return detail::worker_main(argc, argv, {detail::Registry::entry(tasks)...});
}
} // namespace submitpp
