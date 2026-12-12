#include <submitpp/submitpp.hpp>
#include "../src/native_status.hpp"
#include <fstream>
#include <iostream>
#include <source_location>
#include <unistd.h>

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using namespace submitpp;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("check failed at line " + std::to_string(__LINE__) + ": " #x); } while (false)

template<class E, class F> E expect(F f, std::source_location where = std::source_location::current()) {
    try { f(); } catch (const E& e) { return e; }
    throw std::runtime_error("Expected exception at line " + std::to_string(where.line()));
}

int add(int a, int b) {
    if (b < 0) throw std::runtime_error("negative input");
    return a+b;
}
constexpr auto sum = task<add>("add");
constexpr auto square = task<[](int i) {
    auto env = worker_environment();
    CHECK(env.input_index==static_cast<std::size_t>(i));
    CHECK(!env.group_id.empty() && env.task_name=="square" && env.task_version==1);
    CHECK(env.input_offset<=env.input_index && env.input_index<env.input_offset+env.submission_count);
    if (env.replay) CHECK(!env.job_id && !env.cpus_per_task && !env.array_index);
    else CHECK(env.job_id && env.array_job_id && env.array_index && env.cpus_per_task==1);
    return i*i;
}>("square");
static_assert(!std::is_constructible_v<Task<add>,std::string&&>);
static_assert(std::ranges::input_range<CompletedJobs<int>> && !std::ranges::forward_range<CompletedJobs<int>>);
static_assert(!std::is_constructible_v<Job<double>,Job<int>>);

struct Fixture {
    fs::path root;
    explicit Fixture(const char* script) {
        char pattern[] = "/tmp/submitpp-XXXXXX";
        CHECK(mkdtemp(pattern));
        root = pattern;
        setenv("SUBMITPP_FIXTURE",pattern,1);
        for (auto key : {"MODE","FAIL_AT","CANCEL_FAIL"}) unsetenv(key);
        for (auto cmd : {"sbatch","squeue","sacct","scancel"}) fs::create_symlink(script,root/cmd);
        std::ofstream(root/"counter") << 100;
    }
    ~Fixture() { std::error_code ec; fs::remove_all(root,ec); }
};

std::string read(const fs::path& path) {
    std::ifstream in(path);
    return {std::istreambuf_iterator<char>(in),{}};
}

void execution(Slurm& slurm, const fs::path& root, char* executable) {
    CHECK(slurm.map_array(square,std::vector<int>{}).empty());
    auto excessive = std::views::iota(std::size_t{0},std::vector<Job<int>>{}.max_size()+1);
    expect<std::length_error>([&]{ slurm.map_array(square,excessive); });
    CHECK(read(root/"counter")=="100");

    auto options = slurm.options();
    fs::path prepared;
    options.on_prepared = [&](const SubmissionInfo& info) {
        auto group = inspect_group(info.group_directory);
        CHECK(group.group_id==info.group_id && group.records.size()==2 && info.total_count==3);
        CHECK(prepared.empty() && group.records.front().state==SubmissionState::planned && read(root/"counter")=="100");
        prepared = info.group_directory;
    };
    auto jobs = Slurm(options).map_array(square,std::vector{0,1,2},{.maximum_elements=2,.parallelism=1});
    CHECK(jobs.group_directory()==prepared);
    CHECK(jobs.results()==std::vector<int>({0,1,4}));
    CHECK(read(root/"queries")=="query\nquery\n");
    CHECK(jobs.statuses()[2].state==State::completed && jobs.refresh().size()==3);
    CHECK(read(root/"queries")=="query\nquery\nquery\nquery\n");
    auto parts = jobs.submissions();
    CHECK(parts.size()==2 && jobs[2].index()==0 && jobs[2].input_index()==2);
    CHECK(inspect_group(jobs.group_directory()).confirmed_submissions()==parts);
    CHECK(slurm.restore_group(square,jobs.group_directory()).results()==jobs.results());
    parts[1].input_offset=0;
    expect<ProtocolError>([&]{ slurm.restore(square,parts[1]); });

    auto dir = jobs[2].directory().string();
    char replay[]="--submitpp-replay", index[]="0";
    char* args[]={executable,replay,dir.data(),index};
    CHECK(run_worker(4,args,square)==0);
    expect<ConfigurationError>([]{ worker_environment(); });

    auto job = slurm.submit(sum,3,7);
    setenv("MODE","slow",1);
    CHECK(!job.wait_for(20ms) && job.wait_for(0ms));
    auto late = slurm.restore_array(square,parts[0].directory);
    CHECK(!late.wait_for(20ms) && late.wait_for(0ms));
    unsetenv("MODE");
    CHECK(job.result()==10 && inspect_submission(job.directory()).submission==job.submission());
    expect<ProtocolError>([&]{ slurm.restore(task<add>("add",2),job.directory()); });
    for (const auto& file : fs::directory_iterator(job.directory()/"results/0")) {
        if (file.path().extension()!=".bin") continue;
        auto bytes = read(file.path());
        CHECK(!bytes.empty());
        bytes.back() ^= 1;
        std::ofstream(file.path(),std::ios::binary) << bytes;
    }
    expect<ProtocolError>([&]{ job.result(); });
    auto failed = slurm.submit(sum,2,-1);
    auto error = expect<RemoteTaskError>([&]{ failed.result(); });
    CHECK(error.remote_message()=="negative input" && error.job_id()==failed.id() && error.directory()==failed.directory());
}

void recovery(Slurm& slurm, const fs::path& root) {
    auto fail_at = std::to_string(std::stoi(read(root/"counter"))+2);
    auto options = slurm.options();
    options.on_prepared = [](const SubmissionInfo&) { throw Error("cannot persist reference"); };
    auto stopped = expect<SubmissionError>([&]{ Slurm(options).submit(sum,1,2); });
    CHECK(stopped.outcome==SubmissionOutcome::not_submitted && stopped.submitted.empty());
    CHECK(inspect_submission(stopped.directory).state==SubmissionState::not_submitted);
    setenv("FAIL_AT",fail_at.c_str(),1);
    auto partial = expect<SubmissionError>([&]{
        slurm.map_array(square,std::vector{0,1,2,3,4},{.maximum_elements=2});
    });
    unsetenv("FAIL_AT");
    auto before = read(root/"queries");
    auto group = inspect_group(partial.group_directory);
    CHECK(read(root/"queries")==before && !group.complete() && group.ambiguous());
    CHECK(group.records.size()==3 && group.records[1].state==SubmissionState::unknown);
    CHECK(group.records[2].state==SubmissionState::planned && group.confirmed_submissions()==partial.submitted);
    expect<ProtocolError>([&]{ slurm.restore_group(square,partial.group_directory); });
    CHECK(slurm.restore_array(square,group.confirmed_submissions()).results()==std::vector<int>({0,1}));
    CHECK(read(root/"counter")==fail_at+"\n");

    setenv("MODE","registration",1);
    auto accepted = expect<SubmissionError>([&]{ slurm.map_array(square,std::vector{0,1}); });
    unsetenv("MODE");
    CHECK(accepted.outcome==SubmissionOutcome::accepted && accepted.stage==SubmissionStage::registration);
    CHECK(accepted.submitted.size()==1 && inspect_group(accepted.group_directory).confirmed_submissions()==accepted.submitted);
    CHECK(slurm.restore(square,accepted.submitted[0],1).result()==1);
}

void cancellation(Slurm& slurm, const fs::path& root) {
    auto jobs = slurm.map_array(square,std::vector{0,1,2});
    auto base = jobs[0].submission_id();
    auto rows = root/(base+".rows");
    auto line = [&](std::string index,std::string state) {
        return base+"_"+index+"|"+state+"|spp-"+jobs[0].execution_id()+"\n";
    };
    std::ofstream(rows) << line("[0-2]","FAILED") << line("1","COMPLETED");
    expect<ProtocolError>([&]{ jobs.states(); });
    std::ofstream(rows) << line("[0,2]","PENDING") << line("1","COMPLETED");
    CHECK(jobs.states()[1]==State::completed);

    // A missing sibling has contradictory history, then accounting goes offline.
    std::ofstream(rows) << line("0","PENDING") << line("2","PENDING");
    std::ofstream(root/(base+".history")) << line("1","RUNNING");
    CHECK(jobs[0].cancel()==CancelResult::requested);
    setenv("MODE","no-history",1);
    CHECK(jobs[2].cancel()==CancelResult::requested);
    CHECK(jobs[0].wait_for(1s) && jobs[0].cancel()==CancelResult::already_finished);
    CHECK(jobs[1].state()==State::completed && read(root/"canceled")==jobs[0].id()+"\n"+jobs[2].id()+"\n");
    expect<JobCanceled>([&]{ jobs[2].result(); });
    setenv("MODE","hold",1);
    std::ofstream(rows) << jobs[0].id() << "|RUNNING|other-execution\n";
    auto restored = slurm.restore(square,jobs[0].directory());
    CHECK(expect<CancellationError>([&]{ restored.cancel(); }).job_id()==restored.id());
}

void completion(Slurm& slurm, const fs::path& root) {
    auto jobs = slurm.map_array(square,std::vector{0,1,2,3,4},{.maximum_elements=2});
    auto stream = as_completed(jobs);
    CHECK(!stream.next_for(0ms) && stream.remaining()==5);
    setenv("MODE","unavailable",1);
    CHECK(expect<QueryError>([&]{ stream.next_for(1s); }).submission()==jobs[0].submission());
    setenv("MODE","hold",1);
    CHECK(!stream.next_for(10ms) && stream.remaining()==5);
    auto last = jobs[4];
    std::ofstream(root/(last.submission_id()+".rows")) << last.id() << "|COMPLETED|spp-" << last.execution_id() << '\n';
    auto rows = root/(jobs[0].submission_id()+".rows");
    auto saved = read(rows);
    std::ofstream{rows};
    CHECK(stream.next_for(1s).value().input_index()==4);
    auto unknown = expect<UnknownJobState>([&]{ stream.next_for(1s); });
    CHECK(unknown.job_id()==jobs[0].id() && unknown.input_index()==0 && stream.remaining()==4);
    std::ofstream(rows) << saved;

    setenv("CANCEL_FAIL",jobs[2].submission_id().c_str(),1);
    auto report = jobs.cancel();
    unsetenv("CANCEL_FAIL");
    CHECK(report.requested.size()==1 && report.already_finished.size()==1 && report.failures.size()==1);
    CHECK(report.failures[0].submission==jobs[2].submission());
    CHECK(jobs.cancel().requested.size()==1 && jobs.wait_for(1s));
    std::vector<std::size_t> remaining;
    for (const auto& job : stream) remaining.push_back(job.input_index());
    CHECK(stream.empty() && remaining==std::vector<std::size_t>({0,1,2,3}));
}

void accounting(SlurmOptions options, const fs::path& root) {
    options.poll_interval=3s;
    options.accounting_grace=20ms;
    auto job = Slurm(options).submit(sum,1,2);
    auto rows = root/(job.id()+".rows"), history = root/(job.id()+".history");
    auto row = [&](const fs::path& file,std::string state,std::string extra="") {
        std::ofstream(file) << job.id() << '|' << state << "|spp-" << job.execution_id() << '|' << extra << '\n';
    };
    row(rows,"SPECIAL_EXIT","JobHeldUser");
    CHECK(job.status().state==State::pending && job.status().reason=="JobHeldUser");
    row(history,"RUNNING");
    std::ofstream{rows};
    CHECK(job.refresh().source==StatusSource::accounting);
    CHECK(expect<UnknownJobState>([&]{ job.wait_for(500ms); }).last_status().source==StatusSource::accounting);
    CHECK(job.state()==State::running);
    expect<CancellationError>([&]{ job.cancel(); });
    row(history,"OUT_OF_MEMORY","0:9");
    CHECK(job.refresh().signal==9);
    row(rows,"RUNNING");
    expect<ProtocolError>([&]{ job.refresh(); });
    CHECK(expect<OutOfMemory>([&]{ job.result(); }).job_id()==job.id());
}

void native_status() {
    using namespace submitpp::detail;
    using namespace submitpp::detail::abi36;
    Manifest m{{"test",1},std::string(32,'a'),3,true,"",0};
    QueryScope scope{true,0};
    Snapshot s(m.count);
    auto add = [&](std::uint32_t i,std::uint32_t flags,const char* range=nullptr,
                   StatusSource source=StatusSource::controller) {
        add_row(s,m,123,scope,m.name().c_str(),125,123,i,range,flags,source,0);
    };
    add(0,JOB_FAILED|JOB_SPECIAL_EXIT);
    CHECK(s.rows[0].state==State::pending && !s.needs_history(scope) && s.needs_history({}));
    add(0,JOB_COMPLETE,nullptr,StatusSource::accounting);
    CHECK(s.rows[0].raw_state=="SPECIAL_EXIT" && !s.conflicts[0]);
    add(NO_VAL,JOB_COMPLETE|JOB_STAGE_OUT,"1-2%1");
    add(2,JOB_FAILED);
    CHECK(s.rows[1].state==State::completing && s.conflicts[2]);
}

int main(int argc, char** argv) try {
    if (is_worker(argc,argv)) return run_worker(argc,argv,sum,square);
    CHECK(argc==2);
    Fixture fixture(argv[1]);
    auto& root = fixture.root;
    SlurmOptions options;
    options.folder = root/"working dir's files";
    options.transport = cli(root);
    options.poll_interval = 2ms;
    options.result_grace = 0ms;
    options.unknown_grace = 0ms;
    Slurm slurm(options);
    execution(slurm,root,argv[0]);
    recovery(slurm,root);
    setenv("MODE","hold",1);
    cancellation(slurm,root);
    completion(slurm,root);
    accounting(options,root);
    native_status();
    CHECK(!native_available(root/"missing.so"));
    expect<ConfigurationError>([&]{ native(root/"missing.so"); });
    expect<ConfigurationError>([]{ native("libc.so.6"); });
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
