#pragma once
#include "abi36.hpp"
#include <filesystem>
#include <mutex>

#if defined(__linux__) && defined(__x86_64__) && defined(__LP64__)
namespace submitpp::detail::abi36 {
// The table is resolved in full before entering any scheduler operation.
struct Api {
    void (*slurm_init)(const char*);
    void (*slurm_fini)();
    int (*slurm_get_errno)();
    char* (*slurm_strerror)(int);
    void (*slurm_init_job_desc_msg)(job_desc_msg_t*);
    int (*slurm_submit_batch_job)(job_desc_msg_t*,submit_response_msg_t**);
    void (*slurm_free_submit_response_response_msg)(submit_response_msg_t*);
    int (*slurm_load_job)(job_info_msg_t**,std::uint32_t,std::uint16_t);
    void (*slurm_free_job_info_msg)(job_info_msg_t*);
    int (*slurm_kill_job2)(const char*,std::uint16_t,std::uint16_t);
    void* (*slurmdb_connection_get)(std::uint16_t*);
    int (*slurmdb_connection_close)(void**);
    List (*slurmdb_jobs_get)(void*,slurmdb_job_cond_t*);
    List (*slurm_list_create)(void (*)(void*));
    void* (*slurm_list_append)(List,void*);
    void (*slurm_list_destroy)(List);
    ListIterator (*slurm_list_iterator_create)(List);
    void (*slurm_list_iterator_destroy)(ListIterator);
    void* (*slurm_list_next)(ListIterator);
};
struct Client {
    void* handle;
    Api api;
    std::mutex mutex;
    Client(void* library, Api functions);
    ~Client();
};
Client& client(const std::filesystem::path& path);
} // namespace submitpp::detail::abi36
#endif
