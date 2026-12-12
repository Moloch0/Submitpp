#include "native_status.hpp"
#include "native_loader.hpp"
#if defined(__linux__) && defined(__x86_64__) && defined(__LP64__)
#include <algorithm>
#include <csignal>
#include <mutex>
#include <unistd.h>

namespace submitpp::detail {
namespace {
using namespace abi36;
std::string reason(const Api& api, int code) {
    auto* text = api.slurm_strerror(code);
    return text ? text : "Slurm error " + std::to_string(code);
}
struct Accounting {
    const Api& api;
    void* connection = api.slurmdb_connection_get(nullptr);
    ~Accounting() { if (connection) api.slurmdb_connection_close(&connection); }
};
void history(const Api& api, Snapshot& states, const Manifest& m, std::uint32_t id, QueryScope scope) {
    Accounting db{api};
    if (!db.connection) throw Error("Slurm accounting unavailable: " + reason(api,api.slurm_get_errno()));
    slurm_selected_step_t step{};
    step.array_task_id = NO_VAL;
    step.het_job_offset = NO_VAL;
    step.step_id.job_id = id;
    step.step_id.step_id = NO_VAL;
    step.step_id.step_het_comp = NO_VAL;
    auto free_list = api.slurm_list_destroy;
    using ListHandle = std::unique_ptr<std::remove_pointer_t<List>,decltype(free_list)>;
    ListHandle steps(api.slurm_list_create(nullptr),free_list);
    if (!steps || !api.slurm_list_append(steps.get(),&step)) throw Error("Cannot allocate SlurmDB step list");
    slurmdb_job_cond_t cond{};
    cond.step_list = steps.get();
    cond.flags = JOBCOND_FLAG_NO_STEP;
    cond.db_flags = SLURMDB_JOB_FLAG_NOTSET;
    cond.exitcode = NO_VAL;
    ListHandle rows(api.slurmdb_jobs_get(db.connection,&cond),free_list);
    if (!rows) throw Error("SlurmDB query failed: " + reason(api,api.slurm_get_errno()));
    auto* it = api.slurm_list_iterator_create(rows.get());
    if (!it) throw Error("Cannot create SlurmDB result iterator");
    std::unique_ptr<std::remove_pointer_t<decltype(it)>,decltype(api.slurm_list_iterator_destroy)>
        guard(it,api.slurm_list_iterator_destroy);
    while (auto* row = static_cast<slurmdb_job_rec_t*>(api.slurm_list_next(it))) {
        add_row(states,m,id,scope,row->jobname,row->jobid,row->array_job_id,row->array_task_id,
                row->array_task_str,row->state,StatusSource::accounting,row->exitcode);
    }
}

class Native final : public Transport {
    Client& owner;
    const Api& api;
public:
    explicit Native(Client& client) : owner(client), api(client.api) {}
    std::string submit(const Request& r) override {
        std::lock_guard lock(owner.mutex);
        const auto& o = r.options;
        job_desc_msg_t d{};
        api.slurm_init_job_desc_msg(&d);
        // All borrowed buffers outlive the synchronous RPC.
        auto script = r.script, name = r.manifest.name(), cwd = r.dir.string();
        auto partition = o.partition, account = o.account, qos = o.qos;
        auto array = r.array, out = r.out, err = r.err;
        d.name = name.data();
        d.script = script.data();
        d.work_dir = cwd.data();
        d.std_out = out.data();
        d.std_err = err.data();
        d.user_id = getuid();
        d.group_id = getgid();
        d.min_nodes = d.max_nodes = d.num_tasks = 1;
        d.cpus_per_task = o.cpus_per_task;
        d.min_cpus = o.cpus_per_task;
        d.time_limit = o.time_limit.count();
        d.requeue = 0;
        if (!partition.empty()) d.partition = partition.data();
        if (!account.empty()) d.account = account.data();
        if (!qos.empty()) d.qos = qos.data();
        if (!array.empty()) d.array_inx = array.data();
        if (o.memory_mb) d.pn_min_memory = o.memory_mb;
        std::vector<char*> env;
        for (auto p = environ; p && *p; ++p) {
            std::string_view var(*p);
            if (!var.starts_with("SLURM_") && !var.starts_with("SBATCH_") && !var.starts_with("SPANK_"))
                env.push_back(*p);
        }
        auto cpus = "SLURM_CPUS_PER_TASK=" + std::to_string(o.cpus_per_task);
        auto submit_dir = "SLURM_SUBMIT_DIR=" + fs::current_path().string();
        env.push_back(cpus.data());
        env.push_back(submit_dir.data());
        d.env_size = env.size();
        env.push_back(nullptr);
        d.environment = env.data();
        submit_response_msg_t* response = nullptr;
        int rc = api.slurm_submit_batch_job(&d,&response);
        int code = api.slurm_get_errno();
        std::unique_ptr<submit_response_msg_t,decltype(api.slurm_free_submit_response_response_msg)>
            guard(response,api.slurm_free_submit_response_response_msg);
        if (rc != SLURM_SUCCESS || !response) {
            auto msg = "slurm_submit_batch_job: " + reason(api,code);
            switch (code) {
            case ESLURM_INVALID_ACCOUNT: case ESLURM_INVALID_QOS: case ESLURM_INVALID_ARRAY:
            case ESLURM_INVALID_PARTITION_NAME: case ESLURM_INVALID_TIME_LIMIT:
            case ESLURM_INVALID_NODE_COUNT: throw Rejected(msg);
            default: throw Error(msg);
            }
        }
        return std::to_string(response->job_id);
    }
    Snapshot query(const std::string& job, const Manifest& m, QueryScope scope) override {
        std::lock_guard lock(owner.mutex);
        auto id = static_cast<std::uint32_t>(number(job));
        Snapshot states(m.count);
        job_info_msg_t* response = nullptr;
        int rc = api.slurm_load_job(&response,id,SHOW_ALL);
        int code = api.slurm_get_errno();
        std::unique_ptr<job_info_msg_t,decltype(api.slurm_free_job_info_msg)> guard(response,api.slurm_free_job_info_msg);
        if (rc == SLURM_SUCCESS && response) {
            for (std::uint32_t i = 0; i < response->record_count; ++i) {
                auto& row = response->job_array[i];
                add_row(states,m,id,scope,row.name,row.job_id,row.array_job_id,row.array_task_id,
                        row.array_task_str,row.job_state,StatusSource::controller,row.exit_code,row.state_desc);
            }
        } else if (code != ESLURM_INVALID_JOB_ID) throw Error("slurm_load_job: " + reason(api,code));
        if (states.needs_history(scope)) history(api,states,m,id,scope);
        return states;
    }
    void cancel(const std::string& id) override {
        std::lock_guard lock(owner.mutex);
        if (api.slurm_kill_job2(id.c_str(),SIGKILL,0) != SLURM_SUCCESS)
            throw Error("slurm_kill_job2: " + reason(api,api.slurm_get_errno()));
    }
};
} // namespace
} // namespace submitpp::detail
#endif
namespace submitpp {
TransportPtr native() { return native(std::filesystem::path{}); }
TransportPtr native(const std::filesystem::path& path) {
#if defined(__linux__) && defined(__x86_64__) && defined(__LP64__)
    return std::make_shared<detail::Native>(detail::abi36::client(path));
#else
    (void)path;
    throw ConfigurationError("Native Slurm requires Linux x86-64 LP64");
#endif
}
} // namespace submitpp
