#include "detail.hpp"
#include <algorithm>
#include <exception>

namespace submitpp {
using namespace std::chrono_literals;

std::string_view to_string(State s) noexcept {
    switch (s) {
    case State::pending: return "PENDING";
    case State::running: return "RUNNING";
    case State::completing: return "COMPLETING";
    case State::completed: return "COMPLETED";
    case State::failed: return "FAILED";
    case State::canceled: return "CANCELLED";
    case State::timeout: return "TIMEOUT";
    case State::node_failure: return "NODE_FAIL";
    case State::out_of_memory: return "OUT_OF_MEMORY";
    case State::preempted: return "PREEMPTED";
    default: return "UNKNOWN";
    }
}
bool terminal(State s) noexcept {
    switch (s) {
    case State::completed: case State::failed: case State::canceled: case State::timeout:
    case State::node_failure: case State::out_of_memory: case State::preempted: return true;
    default: return false;
    }
}

namespace detail {
JobStatus classify(std::string raw, StatusSource source) {
    JobStatus result;
    result.source = source;
    result.raw_state = std::move(raw);
    auto s = std::string_view(result.raw_state).substr(0,result.raw_state.find_first_of(" +\r"));
    for (auto state : {State::pending, State::running, State::completing, State::completed,
            State::failed, State::canceled, State::timeout, State::node_failure, State::out_of_memory,
            State::preempted}) if (to_string(state)==s) result.state = state;
    if (s=="CONFIGURING" || s=="REQUEUED" || s=="REQUEUE_HOLD" || s=="REQUEUE_FED" ||
        s=="SPECIAL_EXIT" || s=="RESV_DEL_HOLD" || s=="POWER_UP_NODE") result.state = State::pending;
    if (s=="SUSPENDED" || s=="STOPPED" || s=="RESIZING" || s=="SIGNALING") result.state = State::running;
    if (s=="STAGE_OUT") result.state = State::completing;
    if (s=="BOOT_FAIL" || s=="DEADLINE" || s=="REVOKED") result.state = State::failed;
    return result;
}
void Snapshot::merge(std::size_t i, const JobStatus& incoming) {
    auto& old = rows.at(i);
    if (old.source==StatusSource::controller && incoming.source==StatusSource::accounting) return;
    if (old.source!=incoming.source) {
        old = incoming;
        conflicts[i] = false;
        return;
    }
    if (old.state!=incoming.state || old.raw_state!=incoming.raw_state ||
        (old.exit_code && incoming.exit_code && old.exit_code!=incoming.exit_code) ||
        (old.signal && incoming.signal && old.signal!=incoming.signal) ||
        (!old.reason.empty() && !incoming.reason.empty() && old.reason!=incoming.reason)) {
        conflicts[i] = true;
        return;
    }
    if (!old.exit_code) old.exit_code = incoming.exit_code;
    if (!old.signal) old.signal = incoming.signal;
    if (old.reason.empty()) old.reason = incoming.reason;
}
bool Snapshot::needs_history(QueryScope scope) const {
    if (scope.target) return rows.at(*scope.target).source==StatusSource::unknown;
    return std::ranges::find(rows,StatusSource::unknown,&JobStatus::source)!=rows.end();
}
// Expand Slurm's compact array notation, e.g. 0-10:2,13%4.
void assign_states(Snapshot& states, std::string_view indexes, const JobStatus& state,
                   QueryScope scope, bool identity_matches) {
    indexes = indexes.substr(0,indexes.find('%'));
    while (!indexes.empty()) {
        auto comma = indexes.find(',');
        auto part = indexes.substr(0,comma);
        auto colon = part.find(':');
        auto step = colon == part.npos ? 1 : number(part.substr(colon+1));
        part = part.substr(0,colon);
        auto dash = part.find('-');
        auto first = number(part.substr(0,dash));
        auto last = dash == part.npos ? first : number(part.substr(dash+1));
        if (!step || first > last || last >= states.rows.size()) throw ProtocolError("Invalid Slurm array range");
        for (auto i = first;; i += step) {
            if (identity_matches) states.merge(i,state);
            else if (scope.strict && scope.includes(i)) throw ProtocolError("Conflicting live array identity");
            if (last - i < step) break;
        }
        if (comma == indexes.npos) break;
        indexes.remove_prefix(comma+1);
    }
}

const Submission& record(const std::shared_ptr<Run>& run) { return run->submission; }
std::string JobHandle::id() const {
    const auto& s = run->submission;
    return s.is_array ? s.id+"_"+std::to_string(index) : s.id;
}
Snapshot Run::query(QueryScope scope) {
    try {
        auto next = transport->query(submission.id,manifest,scope);
        if (next.rows.size()!=states_.size()) throw ProtocolError("Invalid scheduler response size");
        return next;
    } catch (const ProtocolError&) { throw; }
    catch (const std::exception& e) { throw QueryError("Query "+submission.id+": "+e.what(),submission); }
}
void Run::update(Snapshot next, std::optional<std::size_t> target) {
    auto now = Clock::now();
    // Validate the full operation scope before changing any cache entry.
    for (std::size_t i=0; i<states_.size(); ++i) {
        auto& row = next.rows[i];
        if (terminal(states_[i].state) && row.source!=StatusSource::unknown && row.state!=states_[i].state)
            next.conflicts[i] = true;
        if (next.conflicts[i] && (!target || *target==i))
            throw ProtocolError("Conflicting scheduler records for "+submission.id+
                                (manifest.array ? "_"+std::to_string(i) : ""));
    }
    finished_ = true;
    for (std::size_t i=0; i<states_.size(); ++i) {
        auto& row = next.rows[i];
        // Cache consistent siblings, but a targeted query may have skipped their history.
        bool skip = next.conflicts[i] || (row.source==StatusSource::unknown &&
                    (terminal(states_[i].state) || (target && i!=*target)));
        if (!skip) {
            states_[i] = std::move(row);
            auto& observed = states_[i];
            bool confirmed = terminal(observed.state) ||
                (observed.source==StatusSource::controller && observed.state!=State::unknown);
            if (confirmed) {
                missing_[i].reset();
                accounting_only_[i].reset();
            } else if (observed.state==State::unknown) {
                if (!missing_[i]) missing_[i] = now;
            } else if (!accounting_only_[i]) accounting_only_[i] = now;
            refresh_[i] = now+poll_interval;
        }
        if (!terminal(states_[i].state)) finished_ = false;
    }
}
Clock::time_point Run::confirmation_deadline(std::size_t i) const {
    bool historical = states_[i].source==StatusSource::accounting && states_[i].state!=State::unknown;
    const auto& since = historical ? accounting_only_[i] : missing_[i];
    auto grace = historical ? accounting_grace : unknown_grace;
    if (!since || grace>=std::chrono::duration_cast<std::chrono::milliseconds>(Clock::time_point::max()-*since))
        return Clock::time_point::max();
    return *since+grace;
}
Clock::time_point Run::next_poll(std::optional<std::size_t> index) {
    std::lock_guard lock(mutex_);
    auto next = Clock::time_point::max();
    auto last = index ? *index+1 : states_.size();
    for (auto i=index.value_or(0); i<last; ++i) {
        if (!terminal(states_[i].state)) next = std::min({next,refresh_[i],confirmation_deadline(i)});
    }
    return next;
}
void Run::check_unknown(std::size_t i) const {
    if (Clock::now()<confirmation_deadline(i)) return;
    auto id = submission.id+(manifest.array ? "_"+std::to_string(i) : "");
    auto message = "Cannot confirm scheduler state of "+id+" ("+submission.directory.string()+")";
    if (states_[i].source==StatusSource::accounting) message += ", accounting only: "+states_[i].raw_state;
    throw UnknownJobState(message,id,submission.directory,submission.input_offset+i,states_[i]);
}
// Caller holds mutex_. A targeted query only needs history for that element.
void Run::refresh_if_due(std::optional<std::size_t> index) {
    if (finished_) return;
    auto now = Clock::now();
    auto last = index ? *index+1 : states_.size();
    for (auto i=index.value_or(0); i<last; ++i) {
        if (!terminal(states_[i].state) && now>=refresh_[i]) {
            update(query({false,index}),index);
            break;
        }
    }
}
JobStatus Run::status(std::size_t i, bool force) {
    std::lock_guard lock(mutex_);
    if (force) update(query({false,i}),i);
    else refresh_if_due(i);
    return states_.at(i);
}
void Run::append_states(std::vector<State>& out) {
    std::lock_guard lock(mutex_);
    refresh_if_due();
    for (const auto& row : states_) out.push_back(row.state);
}
void Run::append_statuses(std::vector<JobStatus>& out, bool force) {
    std::lock_guard lock(mutex_);
    if (force) update(query());
    else refresh_if_due();
    out.insert(out.end(),states_.begin(),states_.end());
}
bool Run::poll_until(Clock::time_point deadline, std::optional<std::size_t> index, std::span<State> out) {
    std::lock_guard lock(mutex_);
    const bool cached = deadline==Clock::time_point::min();
    if (!cached) {
        if (Clock::now()>=deadline) return false;
        refresh_if_due(index);
        // Keep late observations in the cache for the next call only.
        if (Clock::now()>=deadline) return false;
    }
    // Copy confirmed siblings before reporting an expired grace period.
    for (std::size_t i=0; i<out.size(); ++i) out[i] = states_[i].state;
    if (!cached) {
        auto last = index ? *index+1 : states_.size();
        for (auto i=index.value_or(0); i<last; ++i) check_unknown(i);
    }
    return index ? terminal(states_[*index].state) : finished_;
}
void Run::verify() {
    auto next = query({true,{}});
    if (std::ranges::any_of(next.rows,[](const auto& s){ return s.source==StatusSource::unknown; }))
        throw ProtocolError("Cannot verify submission identity and range: "+submission.id);
    update(std::move(next));
}
JobStatus JobHandle::status(bool force) const { return run->status(index,force); }
static Clock::time_point next_poll(const Runs& runs) {
    auto next = Clock::time_point::max();
    for (const auto& run : runs) next = std::min(next,run->next_poll());
    return next;
}
std::vector<State> snapshot(const Runs& runs) {
    std::vector<State> out;
    for (const auto& run : runs) run->append_states(out);
    return out;
}
std::vector<JobStatus> statuses(const Runs& runs, bool force) {
    std::vector<JobStatus> out;
    for (const auto& run : runs) run->append_statuses(out,force);
    return out;
}

template<class Poll, class Wake>
static bool wait_until(std::optional<std::chrono::milliseconds> timeout, Wake wake, Poll poll) {
    auto start = Clock::now();
    auto limit = Clock::time_point::max();
    if (timeout && *timeout < std::chrono::duration_cast<std::chrono::milliseconds>(limit-start))
        limit = start+std::max(0ms,*timeout);
    if (poll(Clock::time_point::min())) return true; // cache only, including zero timeout
    while (Clock::now()<limit) {
        if (poll(limit)) return true;
        if (Clock::now()>=limit) break;
        auto next = wake();
        // Another thread could have confirmed every element since the poll.
        if (next!=Clock::time_point::max()) std::this_thread::sleep_until(std::min(next,limit));
    }
    return false;
}
std::vector<State> wait_any(const Runs& runs, const std::vector<bool>& seen, std::size_t& cursor,
                            std::optional<std::chrono::milliseconds> timeout) {
    std::vector<State> states(seen.size(),State::unknown);
    // Restored subsets can have gaps in input_offset. Use positions in this collection.
    std::vector<std::size_t> offsets;
    std::size_t offset = 0;
    for (const auto& run : runs) {
        offsets.push_back(offset);
        offset += run->submission.count;
    }
    bool found = wait_until(timeout,[&]{ return next_poll(runs); },[&](auto deadline) {
        std::exception_ptr failure;
        const auto start = cursor;
        const bool cached = deadline==Clock::time_point::min();
        for (std::size_t n=0; n<runs.size(); ++n) {
            const auto index = (start+n)%runs.size();
            if (!cached) {
                if (Clock::now()>=deadline) break;
                cursor = (index+1)%runs.size();
            }
            auto slice = std::span(states).subspan(offsets[index],runs[index]->submission.count);
            try { runs[index]->poll_until(deadline,{},slice); }
            catch (const Error&) { if (!failure) failure = std::current_exception(); }
        }
        for (std::size_t i=0; i<states.size(); ++i)
            if (!seen[i] && terminal(states[i])) return true;
        if (failure) std::rethrow_exception(failure);
        return false;
    });
    if (!found) states.clear();
    return states;
}
bool wait_all(const Runs& runs, std::optional<std::chrono::milliseconds> timeout) {
    return wait_until(timeout,[&]{ return next_poll(runs); },[&](auto deadline) {
        bool done = true;
        for (const auto& run : runs) {
            if (!run->poll_until(deadline)) done = false;
        }
        return done;
    });
}
bool JobHandle::wait(std::optional<std::chrono::milliseconds> timeout) const {
    return wait_until(timeout,[&]{ return run->next_poll(index); },[&](auto deadline) {
        return run->poll_until(deadline,index);
    });
}

bool Run::cancel(std::optional<std::size_t> index) try {
    std::lock_guard lock(mutex_);
    if (finished_ || (index && terminal(states_.at(*index).state))) return false;
    auto next = query({true,index});
    const auto first = index.value_or(0), last = index ? first+1 : next.rows.size();
    bool active = false;
    for (auto i=first; i<last; ++i) {
        if (next.conflicts[i]) throw ProtocolError("Conflicting scheduler records for "+submission.id);
        if (terminal(next.rows[i].state)) continue;
        if (terminal(states_[i].state) && next.rows[i].source==StatusSource::unknown) continue;
        if (next.rows[i].source!=StatusSource::controller || next.rows[i].state==State::unknown || terminal(states_[i].state))
            throw ProtocolError("Cannot verify active job "+submission.id+" at index "+std::to_string(i));
        active = true;
    }
    update(std::move(next),index);
    if (active) {
        auto id = submission.id;
        if (index && manifest.array) id += "_"+std::to_string(*index);
        transport->cancel(id);
        for (auto i=first; i<last; ++i) refresh_[i] = {};
    }
    return active;
} catch (const std::exception& e) {
    auto id = submission.id+(index && manifest.array ? "_"+std::to_string(*index) : "");
    throw CancellationError("Cancel "+id+": "+e.what(),submission,id);
}
CancelResult JobHandle::cancel() const {
    return run->cancel(index) ? CancelResult::requested : CancelResult::already_finished;
}
CancellationReport cancel_all(const Runs& runs) {
    CancellationReport report;
    for (const auto& run : runs) {
        try {
            auto& bucket = run->cancel(std::nullopt) ? report.requested : report.already_finished;
            bucket.push_back(run->submission);
        } catch (const CancellationError& e) { report.failures.push_back({run->submission,e.what()}); }
    }
    return report;
}

Json JobHandle::read_result() const {
    wait(std::nullopt);
    auto state = status(false).state;
    const auto& dir = run->submission.directory;
    auto message = "Job "+id()+" "+std::string(to_string(state))+", see "+
        (dir/"logs"/(std::to_string(index)+".err")).string();
    switch (state) {
    case State::canceled: throw JobCanceled(message,id(),state,dir);
    case State::timeout: throw JobTimeout(message,id(),state,dir);
    case State::node_failure: throw NodeFailure(message,id(),state,dir);
    case State::out_of_memory: throw OutOfMemory(message,id(),state,dir);
    case State::preempted: throw JobPreempted(message,id(),state,dir);
    case State::completed: case State::failed: break;
    default: throw JobExecutionError(message,id(),state,dir);
    }
    auto deadline = Clock::now()+run->result_grace;
    for (;;) {
        try {
            auto result = load_result(dir,run->manifest,index,id());
            if (state!=State::completed) throw JobExecutionError(message,id(),state,dir);
            return result;
        } catch (const ResultPending&) {
            if (Clock::now()>=deadline) {
                if (state==State::failed) throw JobExecutionError(message,id(),state,dir);
                throw;
            }
            std::this_thread::sleep_until(std::min(deadline,Clock::now()+100ms));
        }
    }
}
} // namespace detail
} // namespace submitpp
