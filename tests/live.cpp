#include <submitpp/submitpp.hpp>
#include <iostream>

using namespace std::chrono_literals;
namespace sp = submitpp;
constexpr auto square = sp::task<[](int n){ return n*n; }>("square");
constexpr auto add = sp::task<[](int a,int b){ return a+b; }>("add");
constexpr auto failure = sp::task<[](int i) {
    if (i == 0) throw std::runtime_error("intentional worker exception");
    std::this_thread::sleep_for(25s);
    return i;
}>("failure-check");
constexpr auto probe = sp::task<[](int i) {
    auto env = sp::worker_environment();
    if (env.input_index!=static_cast<std::size_t>(i) || env.replay || !env.job_id ||
        env.group_id.empty() || env.task_name!="environment-probe" || env.task_version!=1 ||
        env.input_offset+env.array_index.value_or(0)!=env.input_index || !env.submission_count ||
        !env.array_job_id || !env.array_index || env.cpus_per_task!=1)
        throw std::runtime_error("Unexpected worker environment");
    return i*i;
}>("environment-probe");
int main(int argc, char** argv) try {
    if (sp::is_worker(argc,argv)) return sp::run_worker(argc,argv,square,add,failure,probe);
    if (argc!=4 && argc!=5) throw sp::ConfigurationError("Use MODE DIR PARTITION [CLI_DIR] or restore DIR INDEX");
    sp::SlurmOptions options;
    options.transport = argc==5 ? sp::cli(argv[4]) : sp::native();
    options.poll_interval=2s;
    if (std::string_view(argv[1])=="restore") {
        auto job = sp::Slurm(options).restore(square,argv[2],std::stoul(argv[3]));
        std::cout << job.id() << ' ' << sp::to_string(job.state()) << std::endl;
        if (!job.wait_for(20s)) return 2;
        std::cout << "restored result=" << job.result() << std::endl;
        return 0;
    }
    options.folder = argv[2];
    options.partition = argv[3];
    options.memory_mb = 256;
    options.time_limit = 2min;
    if (std::string_view(argv[1])=="group" || std::string_view(argv[1])=="recover") {
        options.on_prepared = [](const sp::SubmissionInfo& info) {
            std::cout << "prepared " << info.group_directory << std::endl;
        };
        sp::Slurm slurm(options);
        auto jobs = std::string_view(argv[1])=="recover" ? slurm.restore_group(probe,argv[2]) :
            slurm.map_array(probe,std::vector{0,1,2},{.maximum_elements=2,.parallelism=1});
        std::cout << "group " << jobs.group_directory() << std::endl;
        for (auto& j : jobs) std::cout << j.id() << " input=" << j.input_index() << std::endl;
        if (!jobs.wait_for(120s)) return 2;
        if (!std::ranges::all_of(jobs.refresh(),sp::terminal,&sp::JobStatus::state)) return 1;
        for (auto& j : sp::as_completed(jobs)) {
            auto status=j.status();
            std::cout << j.id() << ' ' << status.raw_state << " result=" << j.result() << std::endl;
        }
        return jobs.results()==std::vector{0,1,4} && jobs.submissions().size()==2 ? 0 : 1;
    }
    if (std::string_view(argv[1])=="cancel") {
        auto jobs=sp::Slurm(options).map_array(failure,std::vector{1,2},{.parallelism=1});
        std::cout << "cancel new array " << jobs[0].submission_id() << ' ' << jobs.group_directory() << std::endl;
        auto report=jobs.cancel();
        for (auto& f : report.failures) std::cerr << f.message << std::endl;
        if (!jobs.wait_for(120s)) return 2;
        for (auto& j : jobs) std::cout << j.id() << ' ' << j.status().raw_state << std::endl;
        return report.requested.size()==1 && std::ranges::all_of(jobs.states(),
            [](sp::State s){return s==sp::State::canceled;}) ? 0 : 1;
    }
    if (std::string_view(argv[1])=="failure") {
        auto jobs = sp::Slurm(options).map_array(failure,std::vector{0,1},{.parallelism=2});
        std::cout << jobs[0].id() << ' ' << jobs[1].id() << ' ' << jobs[0].directory() << std::endl;
        for (int i=0; i<10 && jobs[1].state()==sp::State::pending; ++i)
            std::this_thread::sleep_for(1s);
        jobs[1].cancel();
        if (!jobs[0].wait_for(90s) || !jobs[1].wait_for(90s)) return 2;
        bool failed=false, canceled=false;
        try { jobs[0].result(); }
        catch (const sp::RemoteTaskError& e) {
            failed = std::string_view(e.what()).ends_with("intentional worker exception");
            std::cout << "RemoteTaskError " << e.what() << '\n';
        }
        try { jobs[1].result(); }
        catch (const sp::JobCanceled& e) {
            canceled = true;
            std::cout << "JobCanceled " << e.what() << '\n';
        }
        return failed && canceled ? 0 : 1;
    }
    if (std::string_view(argv[1])!="submit") return 2;
    auto job = sp::Slurm(options).submit(add,7,11);
    std::cout << job.id() << ' ' << job.directory() << std::endl;
    if (!job.wait_for(3min)) return 2;
    auto result = job.result();
    std::cout << "single result=" << result << std::endl;
    return result==18 ? 0 : 1;
} catch(const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
