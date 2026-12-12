#include "native_loader.hpp"
#include <submitpp/submitpp.hpp>
#if defined(__linux__) && defined(__x86_64__) && defined(__LP64__)
#include <cstring>
#include <dlfcn.h>
#include <link.h>

namespace submitpp::detail::abi36 {
namespace {
// GridView 20.11.8. A matching API number alone cannot identify a vendor layout.
constexpr unsigned char build_id[] = {
    0x00,0x0e,0x7a,0x49,0x09,0x85,0x1f,0x9d,0x7a,0x6c,
    0x04,0x36,0xfb,0xdc,0xf5,0x67,0xc1,0x9b,0x6b,0xae
};
// Read notes from the loaded object, even for a path found by the dynamic linker.
int matches_build(dl_phdr_info* info, std::size_t, void* context) {
    auto* map = static_cast<link_map*>(context);
    if (map->l_addr!=info->dlpi_addr) return 0;
    for (std::size_t i=0; i<info->dlpi_phnum; ++i) {
        const auto& p = info->dlpi_phdr[i];
        if (p.p_type!=PT_NOTE) continue;
        auto* data = reinterpret_cast<const unsigned char*>(info->dlpi_addr+p.p_vaddr);
        auto size = p.p_filesz;
        while (size>=sizeof(Elf64_Nhdr)) {
            Elf64_Nhdr note;
            std::memcpy(&note,data,sizeof(note));
            auto names = (std::size_t(note.n_namesz)+3) & ~std::size_t(3);
            auto desc = (std::size_t(note.n_descsz)+3) & ~std::size_t(3);
            auto bytes = sizeof(note)+names+desc;
            if (bytes>size) break;
            auto* name = data+sizeof(note);
            if (note.n_type==NT_GNU_BUILD_ID && note.n_namesz==4 && note.n_descsz==sizeof(build_id) &&
                std::memcmp(name,"GNU",4)==0 && std::memcmp(name+names,build_id,sizeof(build_id))==0) return 1;
            data += bytes;
            size -= bytes;
        }
    }
    return 0;
}
struct Close { void operator()(void* handle) const { dlclose(handle); } };
using Library = std::unique_ptr<void,Close>;
Library open(const char* path, int flags) {
    Library library(dlopen(path,RTLD_NOW|flags));
    if (!library) {
        const char* error = dlerror();
        throw ConfigurationError(std::string("Cannot load ")+path+": "+(error ? error : "dlopen failed"));
    }
    return library;
}
template<class F> F symbol(void* handle, const char* name) {
    auto* ptr = dlsym(handle,name);
    if (!ptr) throw ConfigurationError(std::string("Missing libslurm symbol: ")+name);
    return reinterpret_cast<F>(ptr);
}
Api resolve(void* handle) {
    auto version = symbol<long(*)()>(handle,"slurm_api_version");
    link_map* map = nullptr;
    if (dlinfo(handle,RTLD_DI_LINKMAP,&map)!=0 || !map || !dl_iterate_phdr(matches_build,map))
        throw ConfigurationError("Unverified libslurm build; expected GridView 20.11.8 x86-64 ABI 36");
    if (version()!=0x240000) throw ConfigurationError("Unsupported libslurm API version, expected ABI 36.0.0");
    Api api{};
#define BIND(name) api.name = symbol<decltype(api.name)>(handle,#name)
    BIND(slurm_init);
    BIND(slurm_fini);
    BIND(slurm_get_errno);
    BIND(slurm_strerror);
    BIND(slurm_init_job_desc_msg);
    BIND(slurm_submit_batch_job);
    BIND(slurm_free_submit_response_response_msg);
    BIND(slurm_load_job);
    BIND(slurm_free_job_info_msg);
    BIND(slurm_kill_job2);
    BIND(slurmdb_connection_get);
    BIND(slurmdb_connection_close);
    BIND(slurmdb_jobs_get);
    BIND(slurm_list_create);
    BIND(slurm_list_append);
    BIND(slurm_list_destroy);
    BIND(slurm_list_iterator_create);
    BIND(slurm_list_iterator_destroy);
    BIND(slurm_list_next);
#undef BIND
    return api;
}
// libslurm maintains process-global state. Probes never initialize it.
Client* load(const std::filesystem::path& path, bool probe) {
    if (path.native().find('\0')!=std::string::npos)
        throw ConfigurationError("Invalid libslurm path");
    static std::mutex lock;
    static std::unique_ptr<Client> active;
    std::lock_guard guard(lock);
    if (active && path.empty()) return active.get();
    const char* name = path.empty() ? "libslurm.so.36" : path.c_str();
    auto library = open(name,RTLD_LOCAL);
    if (active) {
        if (active->handle!=library.get()) throw ConfigurationError("A different libslurm is already active");
        return active.get();
    }
    auto api = resolve(library.get());
    if (probe) return nullptr;
    // Slurm's authentication and accounting plugins import symbols from libslurm.
    auto global = open(name,RTLD_NOLOAD|RTLD_GLOBAL);
    if (global!=library) throw ConfigurationError("Unexpected libslurm handle during plugin setup");
    active = std::make_unique<Client>(global.get(),api);
    global.release();
    return active.get();
}
} // namespace
Client::Client(void* library, Api functions) : handle(library), api(functions) { api.slurm_init(nullptr); }
Client::~Client() { api.slurm_fini(); dlclose(handle); }
Client& client(const std::filesystem::path& path) { return *load(path,false); }
} // namespace submitpp::detail::abi36
#endif

namespace submitpp {
bool native_available(const std::filesystem::path& path) noexcept {
#if defined(__linux__) && defined(__x86_64__) && defined(__LP64__)
    try { detail::abi36::load(path,true); return true; }
    catch (...) { return false; }
#else
    (void)path;
    return false;
#endif
}
} // namespace submitpp
