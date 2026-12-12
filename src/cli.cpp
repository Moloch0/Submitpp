#include "detail.hpp"
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <sstream>
#include <algorithm>

namespace submitpp::detail {
namespace {
struct CommandResult {
    int code;
    std::string out, err;
};
using File = std::unique_ptr<std::FILE, decltype(&std::fclose)>;
std::string contents(FILE* file) {
    std::rewind(file);
    std::string data;
    char buffer[4096];
    while (auto n = std::fread(buffer,1,sizeof(buffer),file)) data.append(buffer,n);
    if (std::ferror(file)) throw Error("Cannot read Slurm command output");
    return data;
}

// argv stays separate even for paths containing quotes or whitespace. Separate
// temporary streams also prevent verbose commands blocking on a full pipe.
CommandResult command(const fs::path& bin, std::vector<std::string> args) {
    if (!bin.empty()) args.front() = (bin / args.front()).string();
    if (!bin.empty() && access(args.front().c_str(),X_OK) != 0)
        throw NotSubmitted(args.front()+": "+std::strerror(errno));
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    File out(std::tmpfile(), std::fclose), err(std::tmpfile(), std::fclose);
    if (!out || !err) throw NotSubmitted("Cannot open command output streams");
    posix_spawn_file_actions_t actions;
    int rc = posix_spawn_file_actions_init(&actions);
    if (rc) throw NotSubmitted(std::strerror(rc));
    pid_t pid;
    rc = posix_spawn_file_actions_adddup2(&actions,fileno(out.get()),STDOUT_FILENO);
    if (!rc) rc = posix_spawn_file_actions_adddup2(&actions,fileno(err.get()),STDERR_FILENO);
    if (!rc) rc = posix_spawnp(&pid,argv[0],&actions,nullptr,argv.data(),environ);
    posix_spawn_file_actions_destroy(&actions);
    if (rc) throw NotSubmitted(args.front()+": "+std::strerror(rc));
    int status;
    while (waitpid(pid,&status,0) < 0) {
        if (errno != EINTR) throw Error("Cannot obtain exit status of " + args.front());
    }
    return {WIFEXITED(status) ? WEXITSTATUS(status) : -1,contents(out.get()),contents(err.get())};
}
void parse_rows(const std::string& text, const std::string& id, const Manifest& m,
                Snapshot& values, StatusSource source, QueryScope scope) {
    std::istringstream lines(text);
    for (std::string row; std::getline(lines,row);) {
        std::istringstream fields(row);
        std::string key,raw,name,extra;
        if (!std::getline(fields,key,'|') || !std::getline(fields,raw,'|') ||
            !std::getline(fields,name,'|')) continue;
        bool element = key.starts_with(id+"_") && key.find('.')==key.npos;
        if (key!=id && !element) continue;
        bool strict = scope.strict && source==StatusSource::controller;
        bool matches = name==m.name();
        if (m.array!=element || (!matches && !element)) {
            if (strict) throw ProtocolError("Conflicting live job identity: "+key);
            continue;
        }
        if (!matches && !strict) continue;
        std::getline(fields,extra,'|');
        auto status = classify(raw,source);
        if (source==StatusSource::controller) status.reason = extra;
        else if (terminal(status.state)) {
            auto colon = extra.find(':');
            if (colon!=extra.npos) {
                status.exit_code = number(extra.substr(0,colon));
                status.signal = number(extra.substr(colon+1));
            }
        }
        if (!element) values.merge(0,status);
        if (element) {
            auto suffix = std::string_view(key).substr(id.size()+1);
            if (suffix.starts_with('[') && suffix.ends_with(']')) suffix = suffix.substr(1,suffix.size()-2);
            assign_states(values,suffix,status,scope,matches);
        }
    }
}
class Cli final : public Transport {
    fs::path bin_;
public:
    explicit Cli(fs::path dir) : bin_(dir.empty() ? dir : fs::absolute(dir)) {}
    std::string submit(const Request& r) override {
        const auto& o = r.options;
        auto path = r.dir / "job.sh";
        try { publish(path,r.script); }
        catch (const std::exception& e) { throw NotSubmitted(e.what()); }
        std::vector<std::string> args{"sbatch","--parsable","--nodes=1","--ntasks=1","--no-requeue",
            "--job-name="+r.manifest.name(), "--chdir="+r.dir.string(), "--output="+r.out,"--error="+r.err,
            "--cpus-per-task="+std::to_string(o.cpus_per_task),"--time="+std::to_string(o.time_limit.count())};
        if (!o.partition.empty()) args.push_back("--partition="+o.partition);
        if (!o.account.empty()) args.push_back("--account="+o.account);
        if (!o.qos.empty()) args.push_back("--qos="+o.qos);
        if (o.memory_mb) args.push_back("--mem="+std::to_string(o.memory_mb)+"M");
        if (!r.array.empty()) args.push_back("--array="+r.array);
        args.push_back(path.string());
        auto result = command(bin_,std::move(args));
        if (result.code) {
            // A failed command or proxy alone does not prove rejection. Only
            // recognize explicit negative scheduler replies without an ID.
            if (result.code==1 && result.out.empty()) {
                for (auto reason : {"Invalid partition name specified", "Node count specification invalid",
                        "Invalid account or account/partition combination specified", "Invalid qos specification",
                        "Invalid job array specification", "Requested time limit is invalid (missing or exceeds some limit)"}) {
                    if (result.err.find(std::string("Batch job submission failed: ")+reason)!=std::string::npos)
                        throw Rejected(result.err);
                }
            }
            throw Error("sbatch exit " + std::to_string(result.code) + ": " + result.err + result.out);
        }
        auto s = result.out;
        while (!s.empty() && (s.back()=='\n' || s.back()=='\r')) s.pop_back();
        if (s.find_first_of("\n\r") != s.npos) throw ProtocolError("Ambiguous sbatch output: "+s);
        return s.substr(0,s.find(';'));
    }
    Snapshot query(const std::string& id, const Manifest& m, QueryScope scope) override {
        Snapshot states(m.count);
        auto q = command(bin_,{"squeue","-h","-r","-t","all","-j",id,"-o","%i|%T|%j|%r"});
        if (!q.code) parse_rows(q.out,id,m,states,StatusSource::controller,scope);
        else if (q.err.find("Invalid job id")==q.err.npos && q.err.find("Invalid job ID")==q.err.npos)
            throw QueryError("squeue: "+q.err);
        if (states.needs_history(scope)) {
            auto acct = command(bin_,{"sacct","-n","-X","-P","-j",id,"-o","JobID%128,State%64,JobName%64,ExitCode"});
            if (acct.code) throw QueryError("sacct: "+acct.err);
            parse_rows(acct.out,id,m,states,StatusSource::accounting,scope);
        }
        return states;
    }
    void cancel(const std::string& id) override {
        auto result = command(bin_,{"scancel",id});
        if (result.code) throw Error("scancel " + id + ": " + result.err);
    }
};
} // namespace
} // namespace submitpp::detail
namespace submitpp {
TransportPtr cli(std::filesystem::path dir) { return std::make_shared<detail::Cli>(std::move(dir)); }
} // namespace submitpp
