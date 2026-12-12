#include "detail.hpp"
#include <sys/stat.h>
#include <unistd.h>
#include <set>

namespace submitpp {
using namespace std::chrono_literals;
namespace fs = std::filesystem;
using detail::Json;
namespace detail {
static std::string quote(const fs::path& path) {
    std::string escaped = "'";
    for (char c : path.string()) {
        if (c == '\'') escaped += "'\\''";
        else escaped += c;
    }
    return escaped + "'";
}

static Request make_request(const SlurmOptions& options, const Manifest& m, const fs::path& dir,
                            std::size_t parallelism) {
    std::string array;
    if (m.array) {
        array = "0-" + std::to_string(m.count - 1);
        if (parallelism) array += "%" + std::to_string(std::min(m.count, parallelism));
    }
    auto script = "#!/bin/sh\nexec " + quote(options.executable) + " --submitpp-worker " + quote(dir) +
                  (m.array ? " \"${SLURM_ARRAY_TASK_ID:?}\"\n" : " 0\n");
    auto prefix = (dir / "logs" / (m.array ? "%a" : "0")).string();
    return {options, m, dir, script, array, prefix+".out", prefix+".err",parallelism};
}
} // namespace detail

Slurm::Slurm(SlurmOptions options) : options_(std::move(options)) {
    auto& o = options_;
    if (!o.transport || !o.cpus_per_task || o.cpus_per_task == UINT16_MAX || o.time_limit.count() <= 0 ||
        o.time_limit.count() >= UINT32_MAX - 1 || o.memory_mb >= (1ULL<<63) ||
        o.poll_interval <= 0ms || o.result_grace < 0ms || o.unknown_grace < 0ms ||
        (o.accounting_grace && *o.accounting_grace < 0ms) || o.folder.empty())
        throw ConfigurationError("Invalid Slurm options");
    o.folder = fs::absolute(o.folder).lexically_normal();
    if (o.folder.string().find('%') != std::string::npos)
        throw ConfigurationError("Slurm log directory cannot contain percent signs");
    o.executable = o.executable.empty() ? fs::read_symlink("/proc/self/exe") : fs::absolute(o.executable).lexically_normal();
}

namespace {
constexpr auto group_protocol = "submitpp-group/1";
void validate_id(const std::string& id) {
    auto n = detail::number(id);
    if (!n || n >= UINT32_MAX-1 || id.front()=='0') throw ProtocolError("Invalid Slurm job ID");
}
void make_private(const fs::path& path) {
    if (::mkdir(path.c_str(),0700)!=0) throw Error("Cannot create private directory: "+path.string());
}
auto timestamp() {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
} // namespace

detail::Runs Slurm::launch(const detail::Key& task, std::size_t count, bool array,
    ArrayOptions opts, const std::function<Json(std::size_t)>& encode) const {
    if (task.name.empty() || !opts.maximum_elements || opts.maximum_elements > UINT32_MAX)
        throw ConfigurationError("Empty task name or invalid maximum_elements");
    if (!count) return {};
    if (!fs::is_regular_file(options_.executable) || access(options_.executable.c_str(),X_OK) != 0)
        throw ConfigurationError("Worker is not executable: " + options_.executable.string());

    detail::Runs runs;
    std::vector<Submission> known;
    std::size_t part = 0;
    auto stage = SubmissionStage::preparation;
    auto outcome = SubmissionOutcome::not_submitted;
    fs::path dir = options_.folder, group_dir;
    Json plan;
    bool planned = false;
    auto summarize = [&](const std::string& state, const std::string& id) {
        if (!planned) return;
        auto& row = plan.at("submissions").at(part);
        row["state"] = state;
        row["id"] = id;
        detail::publish(group_dir/"submissions.json",plan.dump(2));
    };
    try {
        fs::create_directories(options_.folder);
        const auto parts = 1+(count-1)/opts.maximum_elements;
        known.reserve(parts);
        runs.reserve(parts);
        std::string group;
        if (array) {
            group = detail::unique_id();
            group_dir = options_.folder/"groups"/group;
            fs::create_directories(group_dir.parent_path());
            make_private(group_dir);
            plan = {{"protocol",group_protocol},{"task",task.name},{"version",task.version},
                    {"group_id",group},{"total_count",count},{"submissions",Json::array()}};
            for (std::size_t offset=0; offset<count;) {
                auto size = std::min(opts.maximum_elements,count-offset);
                plan["submissions"].push_back({{"execution",detail::unique_id()},{"input_offset",offset},
                                               {"count",size},{"state","planned"},{"id",""}});
                offset += size;
            }
            detail::publish(group_dir/"submissions.json",plan.dump(2));
            planned = true;
            if (options_.on_prepared) {
                dir = options_.folder/plan.at("submissions").at(0).at("execution").get<std::string>();
                options_.on_prepared({group,group_dir,count,{},{}});
            }
        }
        for (std::size_t start=0; start<count; ++part) {
            outcome = SubmissionOutcome::not_submitted;
            stage = SubmissionStage::preparation;
            auto size = std::min(opts.maximum_elements,count-start);
            auto uuid = array ? plan.at("submissions").at(part).at("execution").get<std::string>() : detail::unique_id();
            dir = options_.folder/uuid;
            make_private(dir);
            detail::Manifest m{task,uuid,size,array,group,start};
            Submission submission{"",dir,size,start,uuid,array,group};
            auto request = detail::make_request(options_,m,dir,opts.parallelism);
            detail::prepare(request,[&](std::size_t i) {
                stage = SubmissionStage::encoding;
                auto value = encode(i);
                stage = SubmissionStage::preparation;
                return value;
            });
            Json record{{"execution",uuid},{"input_offset",start},{"submission_time",timestamp()}};
            if (array) record["group_id"] = group;
            auto save = [&](const std::string& state, const std::string& id) {
                record["state"] = state;
                record["id"] = id;
                detail::publish(dir/"submission.json",record.dump(2));
            };
            save("submitting","");
            if (!array && options_.on_prepared) {
                try { options_.on_prepared({{},{},count,uuid,dir}); }
                catch (...) {
                    try { save("not_submitted",""); } catch (...) {}
                    throw;
                }
            }
            summarize("submitting","");
            stage = SubmissionStage::dispatch;
            outcome = SubmissionOutcome::unknown;
            try {
                submission.id = options_.transport->submit(request);
                validate_id(submission.id);
            } catch (const detail::NotSubmitted&) {
                outcome = SubmissionOutcome::not_submitted;
                try { save("not_submitted",""); } catch (...) {}
                throw;
            } catch (const detail::Rejected&) {
                outcome = SubmissionOutcome::rejected;
                try { save("rejected",""); } catch (...) {}
                throw;
            } catch (...) {
                try { save("unknown",""); } catch (...) {}
                throw;
            }
            // Capacity and all strings other than the returned ID were allocated before dispatch.
            known.push_back(std::move(submission));
            outcome = SubmissionOutcome::accepted;
            stage = SubmissionStage::registration;
            save("submitted",known.back().id);
            summarize("submitted",known.back().id);
            runs.push_back(std::make_shared<detail::Run>(options_,std::move(m),known.back()));
            start += size;
        }
        return runs;
    } catch (...) {
        try {
            switch (outcome) {
            case SubmissionOutcome::accepted: summarize("submitted",known.back().id); break;
            case SubmissionOutcome::unknown: summarize("unknown",""); break;
            case SubmissionOutcome::rejected: summarize("rejected",""); break;
            case SubmissionOutcome::not_submitted: summarize("not_submitted",""); break;
            }
        } catch (...) {} // preserve the original failure even if the filesystem is unavailable
        std::string message = "Submission " + dir.string();
        try { throw; }
        catch (const std::exception& e) { message += ": "+std::string(e.what()); }
        catch (...) { message += ": non-standard exception"; }
        throw SubmissionError(message,std::move(known),dir,group_dir,part,outcome,stage);
    }
}

detail::Runs Slurm::open_parts(const detail::Key& task, std::vector<Submission> parts) const {
    std::ranges::sort(parts,{},&Submission::input_offset);
    detail::Runs runs;
    std::set<std::string> ids, executions;
    std::size_t end = 0;
    for (const auto& s : parts) {
        if (s.group_id!=parts.front().group_id || (parts.size()>1 && s.group_id.empty()) ||
            s.directory.parent_path()!=parts.front().directory.parent_path() || s.input_offset<end ||
            !ids.insert(s.id).second || !executions.insert(s.execution_id).second)
            throw ProtocolError("Mixed, overlapping or duplicate submissions");
        runs.push_back(open(task,s.directory,0,&s,true));
        end = s.input_offset+s.count;
    }
    return runs;
}

namespace {
using SS = SubmissionState;
fs::path normalize(const fs::path& path) {
    auto dir = fs::absolute(path).lexically_normal();
    return dir.filename().empty() ? dir.parent_path() : dir;
}
SS read_state(const Json& row, const std::string& id) {
    auto state = row.at("state").get<std::string>();
    if (state=="submitted") {
        validate_id(id);
        return SS::submitted;
    }
    if (!id.empty()) throw ProtocolError("Unexpected Slurm ID in unconfirmed submission");
    if (state=="planned") return SS::planned;
    if (state=="not_submitted") return SS::not_submitted;
    if (state=="rejected") return SS::rejected;
    if (state=="submitting") return SS::submitting;
    if (state=="unknown") return SS::unknown;
    throw ProtocolError("Unknown submission state: "+state);
}
SubmissionRecord physical_record(const fs::path& dir, const detail::Manifest& m) {
    SubmissionRecord record{{"",dir,m.count,m.offset,m.uuid,m.array,m.group},SS::unknown,m.task.name,m.task.version};
    auto file = dir/"submission.json";
    if (!fs::is_regular_file(file)) return record;
    auto j = detail::read_json(file);
    if (j.at("execution")!=m.uuid || j.value("group_id","")!=m.group ||
        detail::unsigned_field(j,"input_offset")!=m.offset) throw ProtocolError("Submission identity mismatch");
    record.submission.id = j.at("id").get<std::string>();
    record.state = read_state(j,record.submission.id);
    if (record.state==SS::planned) throw ProtocolError("Invalid physical submission state");
    return record;
}
bool definitive(SS state) {
    return state==SS::submitted || state==SS::rejected || state==SS::not_submitted;
}
void reconcile(SubmissionRecord& plan, const SubmissionRecord& receipt) {
    auto& s = plan.submission;
    const auto& r = receipt.submission;
    if (plan.task_name!=receipt.task_name || plan.task_version!=receipt.task_version ||
        s.execution_id!=r.execution_id || s.group_id!=r.group_id || !r.is_array ||
        s.count!=r.count || s.input_offset!=r.input_offset ||
        (definitive(plan.state) && definitive(receipt.state) &&
         (plan.state!=receipt.state || s.id!=r.id))) throw ProtocolError("Conflicting group and physical records");
    if (definitive(receipt.state)) plan = receipt;
    else if (!definitive(plan.state)) {
        // A durable intent must not look like an unstarted plan after a crash.
        plan.state = plan.state==SS::unknown ? SS::unknown : receipt.state;
    }
}
} // namespace

SubmissionRecord inspect_submission(const fs::path& path) try {
    auto dir = normalize(path);
    return physical_record(dir,detail::load_manifest(dir));
} catch (const Json::exception& e) { throw ProtocolError(e.what()); }

bool SubmissionGroup::complete() const noexcept {
    return std::ranges::all_of(records,[](const auto& r){ return r.state==SS::submitted; });
}
bool SubmissionGroup::ambiguous() const noexcept {
    return std::ranges::any_of(records,[](const auto& r){ return r.state==SS::submitting || r.state==SS::unknown; });
}
std::vector<Submission> SubmissionGroup::confirmed_submissions() const {
    std::vector<Submission> parts;
    for (const auto& r : records) if (r.state==SS::submitted) parts.push_back(r.submission);
    return parts;
}
SubmissionGroup inspect_group(const fs::path& path) try {
    auto dir = normalize(path);
    auto plan = detail::read_json(dir/"submissions.json");
    auto version = detail::unsigned_field(plan,"version");
    SubmissionGroup group{plan.at("group_id"),plan.at("task"),static_cast<std::uint32_t>(version),
                          detail::unsigned_field(plan,"total_count"),{}};
    const auto& rows = plan.at("submissions");
    if (plan.at("protocol")!=group_protocol || !detail::valid_uuid(group.group_id) ||
        dir.filename()!=group.group_id || group.task_name.empty() || version>UINT32_MAX ||
        !rows.is_array() || !group.total_count) throw ProtocolError("Invalid group identity or task");
    std::set<std::string> ids, executions;
    std::size_t offset=0;
    for (const auto& row : rows) {
        auto uuid = row.at("execution").get<std::string>();
        auto count = detail::unsigned_field(row,"count");
        auto id = row.at("id").get<std::string>();
        auto state = read_state(row,id);
        if (!detail::valid_uuid(uuid) || !executions.insert(uuid).second || !count || count>UINT32_MAX ||
            count>group.total_count-offset || detail::unsigned_field(row,"input_offset")!=offset)
            throw ProtocolError("Invalid submission plan or input range");
        auto physical = dir.parent_path().parent_path()/uuid;
        SubmissionRecord record{{id,physical,count,offset,uuid,true,group.group_id},state,
                                group.task_name,group.task_version};
        // An unstarted part or an encoding failure can legitimately lack a manifest.
        if (fs::exists(physical/"manifest.json")) {
            auto receipt = inspect_submission(physical);
            reconcile(record,receipt);
        } else if (state==SS::submitted || fs::exists(physical/"submission.json")) {
            throw ProtocolError("Missing manifest for recorded submission: "+uuid);
        }
        if (record.state==SS::submitted && !ids.insert(record.submission.id).second)
            throw ProtocolError("Duplicate Slurm ID in group");
        group.records.push_back(std::move(record));
        offset += count;
    }
    if (offset!=group.total_count) throw ProtocolError("Incomplete group coverage");
    return group;
} catch (const Json::exception& e) { throw ProtocolError(e.what()); }

std::shared_ptr<detail::Run> Slurm::open(const detail::Key& task, const Path& path, std::size_t i,
                                         const Submission* supplied, bool array, bool from_group) const try {
    auto dir = normalize(path);
    auto m = detail::load_manifest(dir);
    if (task!=m.task || i>=m.count || (array && !m.array))
        throw ProtocolError("Task, version, array or index mismatch");
    auto receipt = physical_record(dir,m);
    auto& s = receipt.submission;
    if (receipt.state==SS::rejected || receipt.state==SS::not_submitted)
        throw ProtocolError("Submission was not accepted");
    if (s.id.empty() && supplied) s.id = supplied->id;
    if (s.id.empty()) throw ProtocolError("Submission has no confirmed Slurm ID: "+dir.string());
    validate_id(s.id);
    if (supplied && *supplied!=s) throw ProtocolError("Supplied submission conflicts with execution record");
    auto run = std::make_shared<detail::Run>(options_,std::move(m),std::move(s));
    if (supplied && (!from_group || receipt.state!=SS::submitted)) run->verify();
    return run;
} catch (const Json::exception& e) { throw ProtocolError(e.what()); }

detail::Runs Slurm::open_group(const detail::Key& task, const Path& path) const {
    auto group = inspect_group(path);
    if (group.task_name!=task.name || group.task_version!=task.version || !group.complete())
        throw ProtocolError("Task mismatch or incomplete submission group");
    detail::Runs runs;
    runs.reserve(group.records.size());
    for (const auto& record : group.records) {
        const auto& s = record.submission;
        // Keep directory recovery lazy when a physical receipt confirms the ID.
        // A group-only ID must be verified with the scheduler before adoption.
        runs.push_back(open(task,s.directory,0,&s,true,true));
    }
    return runs;
}
} // namespace submitpp
