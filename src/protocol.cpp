#include "detail.hpp"
#include <zlib.h>
#include <array>
#include <fstream>
#include <iostream>
#include <cstdlib>

namespace submitpp::detail {
namespace {
// Each worker process invokes one task. Publish a copy to all application threads.
std::mutex environment_mutex;
std::optional<WorkerEnvironment> environment;
struct EnvironmentScope {
    explicit EnvironmentScope(WorkerEnvironment value) {
        std::lock_guard lock(environment_mutex);
        if (environment) throw ConfigurationError("Worker already active");
        environment = std::move(value);
    }
    ~EnvironmentScope() {
        std::lock_guard lock(environment_mutex);
        environment.reset();
    }
};
constexpr auto protocol = "submitpp/1";
constexpr std::size_t index_size = 24; // little-endian offset, length, CRC32 as u64

std::string env(const char* name) {
    auto value = std::getenv(name);
    return value ? value : "";
}

std::ofstream output(const fs::path& path) {
    std::ofstream file;
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file.open(path, std::ios::binary | std::ios::trunc);
    return file;
}
void put64(std::ostream& file, std::uint64_t n) {
    for (unsigned i = 0; i < 8; ++i) file.put(static_cast<char>(n >> (8*i)));
}
std::uint64_t get64(std::istream& file) {
    std::uint64_t value = 0;
    for (unsigned i = 0; i < 8; ++i) {
        int c = file.get();
        if (c < 0) throw ProtocolError("Truncated index or result header");
        value |= std::uint64_t(c) << (8*i);
    }
    return value;
}
std::uint64_t checksum(const Bytes& bytes) {
    return crc32_z(0, bytes.data(), bytes.size());
}
Json unpack(const fs::path& path, std::uint64_t offset, std::uint64_t length, std::uint64_t crc) {
    auto size = fs::file_size(path);
    if (offset > size || length > size-offset || !length) throw ProtocolError("Invalid payload extent");
    std::ifstream file(path, std::ios::binary);
    Bytes data(length);
    if (!file.seekg(offset).read(reinterpret_cast<char*>(data.data()), length) || checksum(data) != crc)
        throw ProtocolError("Truncated or corrupted payload: " + path.string());
    return Json::from_msgpack(data);
}
Json identity(const Manifest& m, std::size_t i) {
    return {{"protocol", protocol}, {"execution", m.uuid}, {"task", m.task.name},
            {"version", m.task.version}, {"index", i}};
}
Json read_input(const fs::path& dir, const Manifest& m, std::size_t i) {
    if (i >= m.count) throw ProtocolError("Task index out of bounds");
    std::ifstream idx(dir / "input.idx", std::ios::binary);
    idx.seekg(index_size * i);
    auto offset = get64(idx);
    auto length = get64(idx);
    auto crc = get64(idx);
    auto frame = unpack(dir / "input.bin", offset, length, crc);
    if (frame.at("identity") != identity(m, i)) throw ProtocolError("Input identity mismatch");
    return std::move(frame.at("args"));
}

void write_result(const fs::path& path, const Json& frame) {
    auto bytes = Json::to_msgpack(frame);
    auto temp = path.string() + ".tmp";
    auto out = output(temp);
    put64(out, bytes.size());
    put64(out, checksum(bytes));
    out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    out.close();
    fs::rename(temp, path);
}
} // namespace

std::string unique_id() {
    std::array<unsigned char, 16> data{};
    std::ifstream random("/dev/urandom", std::ios::binary);
    if (!random.read(reinterpret_cast<char*>(data.data()), data.size())) throw Error("Cannot allocate run ID");
    constexpr std::string_view hex = "0123456789abcdef";
    std::string id;
    for (auto b : data) { id += hex[b >> 4]; id += hex[b & 15]; }
    return id;
}
void publish(const fs::path& path, std::string_view data) {
    auto temp = path.string() + ".tmp-" + unique_id();
    auto out = output(temp);
    out.write(data.data(), data.size());
    out.close();
    fs::rename(temp, path);
}
Json read_json(const fs::path& path) {
    std::ifstream f(path);
    if (!f) throw ProtocolError("Cannot read " + path.string());
    try { return Json::parse(f); }
    catch (const Json::exception& e) { throw ProtocolError(path.string() + ": " + e.what()); }
}
Manifest load_manifest(const fs::path& dir) {
    auto j = read_json(dir / "manifest.json");
    try {
        if (j.at("protocol") != protocol) throw ProtocolError("Unknown manifest protocol");
        auto version = unsigned_field(j,"version");
        Manifest m{{j.at("task"), static_cast<std::uint32_t>(version)},j.at("execution"),
                   unsigned_field(j,"count"),j.at("array"),j.value("group_id",""),0};
        if (j.contains("input_offset")) m.offset = unsigned_field(j,"input_offset");
        else if (j.contains("group_id")) throw ProtocolError("Missing group input offset");
        else if (m.array && fs::exists(dir/"submission.json")) { // 0.1 directories
            auto record = read_json(dir/"submission.json");
            if (record.at("execution") != m.uuid) throw ProtocolError("Legacy identity mismatch");
            m.offset = unsigned_field(record,"input_offset");
        }
        if (version > UINT32_MAX || m.task.name.empty() || !valid_uuid(m.uuid) ||
            m.count == 0 || m.count > UINT32_MAX || m.offset > SIZE_MAX-m.count ||
            (!m.array && (m.count != 1 || m.offset != 0 || !m.group.empty())) ||
            (j.contains("group_id") && !valid_uuid(m.group))) throw ProtocolError("Invalid manifest");
        return m;
    } catch (const Json::exception& e) { throw ProtocolError(e.what()); }
}
void prepare(const Request& r, const std::function<Json(std::size_t)>& encode) {
    auto& m = r.manifest;
    fs::create_directory(r.dir / "logs");
    fs::create_directory(r.dir / "results");
    auto data = output(r.dir / "input.bin");
    auto idx = output(r.dir / "input.idx");
    for (std::size_t i = 0; i < m.count; ++i) {
        auto bytes = Json::to_msgpack({{"identity", identity(m,i)}, {"args", encode(i)}});
        put64(idx, data.tellp());
        put64(idx, bytes.size());
        put64(idx, checksum(bytes));
        data.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }
    data.close();
    idx.close();
    Json manifest{{"protocol", protocol}, {"execution", m.uuid}, {"task", m.task.name},
                  {"version", m.task.version}, {"count", m.count}, {"array", m.array},
                  {"executable", r.options.executable.string()}, {"partition", r.options.partition},
                  {"cpus_per_task", r.options.cpus_per_task}, {"memory_mb", r.options.memory_mb},
                  {"time_minutes", r.options.time_limit.count()}, {"array_spec", r.array}};
    manifest["account"] = r.options.account;
    manifest["qos"] = r.options.qos;
    manifest["input_offset"] = m.offset;
    manifest["requested_parallelism"] = r.parallelism;
    if (!m.group.empty()) manifest["group_id"] = m.group;
    publish(r.dir / "manifest.json", manifest.dump(2));
}

Json load_result(const fs::path& dir, const Manifest& m, std::size_t i, const std::string& id) {
    try {
        auto folder = dir / "results" / std::to_string(i);
        const auto current = folder / "current.json";
        if (!fs::exists(current)) throw ResultPending(id + ": worker did not publish an attempt");
        auto marker = read_json(current);
        auto attempt = marker.at("attempt").get<std::string>();
        if (attempt.size() != 32 || attempt.find_first_not_of("0123456789abcdef") != std::string::npos)
            throw ProtocolError("Invalid attempt ID");
        auto path = folder / (attempt + ".bin");
        if (!fs::exists(path)) throw ResultPending(id + ": result is missing: " + path.string());
        std::ifstream in(path, std::ios::binary);
        auto size = get64(in);
        auto crc = get64(in);
        if (size != fs::file_size(path) - 16) throw ProtocolError("Result length mismatch");
        auto frame = unpack(path, 16, size, crc);
        if (read_json(current) != marker) throw ResultPending(id + ": attempt changed while reading");
        if (frame.at("identity") != identity(m,i) || frame.at("attempt") != attempt || frame.at("job") != id)
            throw ProtocolError("Result identity mismatch");
        if (frame.at("status") == "error") throw RemoteTaskError(id,dir,frame.at("error").get<std::string>());
        if (frame.at("status") == "protocol_error") throw ProtocolError(frame.at("error").get<std::string>());
        if (frame.at("status") != "success") throw ProtocolError("Unknown result status");
        return std::move(frame.at("value"));
    } catch (const Error&) { throw; }
    catch (const std::exception& e) { throw ProtocolError(id + ": " + e.what()); }
}

int worker_main(int argc, char** argv, std::initializer_list<Entry> entries) noexcept {
    try {
        if (argc != 4 || !is_worker(argc, argv)) throw ConfigurationError("Expected worker mode, directory and index");
        fs::path dir(argv[2]);
        auto i = number(argv[3]);
        auto m = load_manifest(dir);
        if (i >= m.count) throw ProtocolError("Index out of bounds");
        auto invoke = [&]() {
            const Entry* match = nullptr;
            for (const auto& entry : entries) {
                if (entry.key != m.task) continue;
                if (match) throw ConfigurationError("Duplicate task registration");
                match = &entry;
            }
            if (!match) throw ConfigurationError("Unregistered task or version: " + m.task.name);
            return match->invoke(read_input(dir,m,i));
        };
        WorkerEnvironment context;
        context.directory = fs::absolute(dir);
        context.execution_id = m.uuid;
        context.group_id = m.group;
        context.task_name = m.task.name;
        context.task_version = m.task.version;
        context.input_offset = m.offset;
        context.submission_count = m.count;
        context.input_index = m.offset+i;
        context.replay = std::string_view(argv[1]) == "--submitpp-replay";
        if (context.replay) {
            EnvironmentScope scope(std::move(context));
            std::cout << invoke().dump() << '\n';
            return 0;
        }
        std::string id = env(m.array ? "SLURM_ARRAY_JOB_ID" : "SLURM_JOB_ID");
        if (!number(id)) throw ProtocolError("Missing Slurm job identity");
        if (m.array) {
            if (number(env("SLURM_ARRAY_TASK_ID")) != i) throw ProtocolError("Array index mismatch");
            id += "_" + std::to_string(i);
        }
        if (auto value = env("SLURM_JOB_ID"); !value.empty()) context.job_id = value;
        if (auto value = env("SLURM_CPUS_PER_TASK"); !value.empty()) context.cpus_per_task = number(value);
        if (m.array) {
            context.array_job_id = env("SLURM_ARRAY_JOB_ID");
            context.array_index = i;
        }
        EnvironmentScope scope(std::move(context));
        auto folder = dir / "results" / std::to_string(i);
        fs::create_directories(folder);
        auto attempt = unique_id();
        publish(folder / "current.json", Json{{"attempt",attempt},{"restart",env("SLURM_RESTART_COUNT")}}.dump());
        Json frame{{"identity",identity(m,i)}, {"job",id}, {"attempt",attempt}};
        int code = 0;
        try {
            frame["value"] = invoke();
            frame["status"] = "success";
        } catch (const std::exception& e) {
            frame["status"] = dynamic_cast<const RemoteTaskError*>(&e) ? "error" : "protocol_error";
            frame["error"] = e.what();
            std::cerr << e.what() << '\n';
            code = 1;
        }
        write_result(folder / (attempt + ".bin"), frame);
        return code;
    } catch (const std::exception& e) {
        std::cerr << "submitpp worker: " << e.what() << '\n';
        return 2;
    } catch (...) { return 2; }
}
} // namespace submitpp::detail

namespace submitpp {
WorkerEnvironment worker_environment() {
    std::lock_guard lock(detail::environment_mutex);
    if (!detail::environment) throw ConfigurationError("No active Submit++ worker");
    return *detail::environment;
}
} // namespace submitpp
