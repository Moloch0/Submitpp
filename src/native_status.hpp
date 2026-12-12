#pragma once
#include "detail.hpp"
#include "abi36.hpp"
#include <sys/wait.h>

namespace submitpp::detail {
// Slurm encodes a base state and optional flags. Do not cache an apparent
// terminal base while requeue, staging, signalling or cleanup is in progress.
inline std::string raw_state(std::uint32_t flags) {
    using namespace abi36;
    if (flags & JOB_SPECIAL_EXIT) return "SPECIAL_EXIT";
    if (flags & JOB_REQUEUE_HOLD) return "REQUEUE_HOLD";
    if (flags & JOB_REQUEUE_FED) return "REQUEUE_FED";
    if (flags & JOB_REQUEUE) return "REQUEUED";
    if (flags & JOB_RESV_DEL_HOLD) return "RESV_DEL_HOLD";
    if (flags & JOB_STAGE_OUT) return "STAGE_OUT";
    if (flags & JOB_COMPLETING) return "COMPLETING";
    if (flags & JOB_SIGNALING) return "SIGNALING";
    if (flags & JOB_CONFIGURING) return "CONFIGURING";
    if (flags & JOB_RESIZING) return "RESIZING";
    if (flags & JOB_STOPPED) return "STOPPED";
    if (flags & JOB_REVOKED) return "REVOKED";
    switch (flags & JOB_STATE_BASE) {
    case JOB_PENDING: return "PENDING";
    case JOB_RUNNING: return "RUNNING";
    case JOB_SUSPENDED: return "SUSPENDED";
    case JOB_COMPLETE: return "COMPLETED";
    case JOB_CANCELLED: return "CANCELLED";
    case JOB_FAILED: return "FAILED";
    case JOB_BOOT_FAIL: return "BOOT_FAIL";
    case JOB_DEADLINE: return "DEADLINE";
    case JOB_TIMEOUT: return "TIMEOUT";
    case JOB_NODE_FAIL: return "NODE_FAIL";
    case JOB_PREEMPTED: return "PREEMPTED";
    case JOB_OOM: return "OUT_OF_MEMORY";
    default: return "UNKNOWN";
    }
}

inline void add_row(Snapshot& states, const Manifest& m, std::uint32_t id, QueryScope scope,
             const char* name, std::uint32_t job_id, std::uint32_t array_id,
             std::uint32_t index, const char* range, std::uint32_t state,
             StatusSource source, std::uint32_t code, const char* description=nullptr) {
    using namespace abi36;
    const bool element = array_id!=0 && array_id!=NO_VAL;
    if (job_id!=id && array_id!=id) return;
    const bool strict = scope.strict && source==StatusSource::controller;
    const bool matches = name && m.name()==name;
    if (element!=m.array || (element && array_id!=id) || (!element && !matches)) {
        if (strict) throw ProtocolError("Conflicting live job identity: "+std::to_string(id));
        return;
    }
    if (!matches && !strict) return;
    auto status = classify(raw_state(state),source);
    if (description) status.reason = description;
    if (terminal(status.state) && code!=NO_VAL && code!=INFINITE) {
        if (WIFEXITED(code)) { status.exit_code = WEXITSTATUS(code); status.signal = 0; }
        else if (WIFSIGNALED(code)) status.signal = WTERMSIG(code);
    }
    if (!element) states.merge(0,status);
    else if (index<states.rows.size()) {
        if (matches) states.merge(index,status);
        else if (scope.includes(index)) throw ProtocolError("Conflicting live array identity");
    } else if (range && *range) assign_states(states,range,status,scope,matches);
    else if (index!=NO_VAL) throw ProtocolError("Unexpected array index");
}

} // namespace submitpp::detail
