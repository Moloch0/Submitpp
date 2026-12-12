#include <submitpp/submitpp.hpp>
#include <iostream>

int square(int n) { return n*n; }
constexpr auto square_task = submitpp::task<square>("square", 1);

int main(int argc, char** argv) try {
    if (submitpp::is_worker(argc,argv)) return submitpp::run_worker(argc,argv,square_task);
    if (argc < 3) {
        std::cerr << "Usage: submitpp-example <job-folder> <partition> [command-directory|native]\n";
        return 2;
    }
    auto transport = submitpp::cli();
    if (argc > 3 && std::string_view(argv[3]) == "native") {
        transport = submitpp::native();
    } else if (argc > 3) transport = submitpp::cli(argv[3]);
    submitpp::Slurm slurm({.folder=argv[1], .partition=argv[2], .cpus_per_task=1,
        .memory_mb=256, .time_limit=std::chrono::minutes(2), .transport=transport});
    auto jobs = slurm.map_array(square_task, std::vector{3,4}, {.parallelism=2});
    for (auto& j : jobs) std::cout << j.id() << ' ' << j.directory() << std::endl;
    for (auto& j : jobs) {
        if (!j.wait_for(std::chrono::minutes(3))) throw submitpp::Error("Still pending: " + j.id());
        std::cout << j.id() << " result=" << j.result() << std::endl;
    }
    return jobs.results() == std::vector{9,16} ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
