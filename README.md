# Submit++

Submit++ 是用于 Linux Slurm 集群的 C++20 作业提交库。把计算函数编译到可执行文件中，提交端写入参数，计算节点直接启动同一个程序，调用者通过 `Job<T>` 取回结果。提交端和计算端均无需 Python、Submitit 或 Paralance。

目前支持单节点、单进程的单作业和作业数组。一个进程可以申请多个 CPU，进程内的并行方式由应用决定。没有 Local Executor，已保存的输入可以在本机独立重放。

Submit++ 受到 [Submitit](https://github.com/facebookincubator/submitit) 启发，借鉴了它的作业提交、句柄管理和结果获取模型。两者使用独立协议。Submitit 使用 Python pickle/cloudpickle，Submit++ 使用预编译任务、MessagePack 和 JSON 元数据，作业目录无法互相恢复。

## 通过 PyPI 安装 C++ SDK

```sh
python -m pip install submitpp
python -m submitpp --version
cmake -S . -B build -DSubmitPP_DIR="$(python -m submitpp --cmakedir)"
cmake --build build
```

后两条命令在你的 C++ 应用目录中执行。应用的 `CMakeLists.txt` 使用同一个导入目标。

```cmake
find_package(SubmitPP CONFIG REQUIRED)
add_executable(app main.cpp)
target_link_libraries(app PRIVATE SubmitPP::submitpp)
```

wheel 提供 C++ 源码、头文件及可迁移的 CMake 配置。Python 3.10+ 用于安装和查询路径，也可以调用 `submitpp.get_cmake_dir()` 和 `submitpp.get_include()`。CMake 使用应用的工具链编译并静态链接 Submit++。不提供 Python 作业接口，运行应用时无需 Python。

## 直接从源码构建

两种方式在编译 C++ 时均需要 CMake 3.20+、支持 C++20 的编译器、nlohmann_json 3.10+ 和 zlib 1.2.9+。构建、安装和下游链接均无需 Slurm 头文件、动态库或命令。CLI 和 Native 共用一个 CMake 目标。

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DSUBMITPP_EXAMPLES=ON -DSUBMITPP_TESTS=ON
cmake --build build -j4
ctest --test-dir build --output-on-failure
cmake --install build --prefix "$PWD/build/install"
```

`ctest` 只运行 `submitpp.offline`。其中包含 Native 状态转换和加载失败检查。真实集群验证工具需单独构建，见[验证记录](https://github.com/Moloch0/Submitpp/blob/main/docs/verification.md)。

从 0.4 升级时移除 `SUBMITPP_NATIVE` 和 `Slurm_ROOT`，把原来的 `SubmitPP::slurm_native` 链接项换为 `SubmitPP::submitpp`。将安装前缀传给 `CMAKE_PREFIX_PATH`，应用使用上面相同的 `find_package` 和链接配置。

## 最小程序

```cpp
#include <submitpp/submitpp.hpp>
#include <iostream>

int add(int a, int b) { return a + b; }
inline constexpr auto sum = submitpp::task<add>("add", 1);

int main(int argc, char** argv) {
    if (submitpp::is_worker(argc, argv))
        return submitpp::run_worker(argc, argv, sum);

    submitpp::Slurm slurm({
        .folder = "jobs",
        .partition = "normal",
        .cpus_per_task = 1,
        .memory_mb = 256,
        .time_limit = std::chrono::minutes(2),
        .transport = submitpp::cli()
    });
    auto job = slurm.submit(sum, 7, 11);
    std::cout << job.id() << ' ' << job.directory() << std::endl;
    std::cout << job.result() << '\n';
}
```

运行应用会提交真实作业。请将可执行文件和 `folder` 放在提交端与计算节点均可访问的共享文件系统中，确保各节点能加载程序依赖。排队和执行期间保持程序路径和版本不变。Worker 在本次作业目录内执行，业务数据路径建议使用绝对路径。

## 拆分数组和跨进程恢复

沿用上面的 `sum` 和 `slurm`，在提交端可以这样管理多个物理数组。

```cpp
std::vector<std::tuple<int,int>> inputs{{1,2}, {3,4}, {5,6}};
auto jobs = slurm.map_array(sum, inputs, {.maximum_elements=2, .parallelism=1});
std::cout << jobs.group_directory() << std::endl;
std::vector<int> values(inputs.size());
for (const auto& job : submitpp::as_completed(jobs))
    values[job.input_index()] = job.result();
```

如需在进程中断后找回本次提交，可用 [`SlurmOptions::on_prepared`](https://github.com/Moloch0/Submitpp/blob/main/docs/api.md#首次提交前登记身份) 在首次远端提交前保存集合目录。另一个连接同一集群的进程可用 `slurm.restore_group(sum, group_directory)` 恢复整组，用 `jobs.submissions()` 保存或传递已确认的物理提交记录。若仅恢复部分数组，`input_index()` 仍指向完整输入，分配结果空间时请使用原始输入总数。

提交进程中断后，`inspect_group()` 可在没有 Slurm 命令的环境中读取集合清单。下面的代码只接管已确认的物理数组，`unknown` 和 `submitting` 仍需另外核实。

```cpp
auto group = submitpp::inspect_group(group_directory);
auto confirmed = group.confirmed_submissions();
auto recovered = slurm.restore_array(sum, confirmed);
auto completed = submitpp::as_completed(recovered);
while (!completed.empty()) {
    if (auto job = completed.next_for(std::chrono::seconds(1)))
        std::cout << job->input_index() << ' ' << job->result() << '\n';
}
```

## 选择 Slurm 访问方式

| `SlurmOptions::transport` | 用途 |
|---|---|
| `submitpp::native()` | 运行时加载 `libslurm.so.36`，直接访问控制器和 SlurmDB |
| `submitpp::native(path)` | 使用明确指定的可信动态库路径 |
| `submitpp::cli()` | 默认使用 `PATH` 下的 Slurm 命令 |
| `submitpp::cli(command_directory)` | 使用指定目录下的 `sbatch`、`sacct`、`squeue` 和 `scancel`，可接入站点命令代理 |

Native 首期仅支持本集群已验证的 Linux x86-64 GridView Slurm 20.11.8 构建。库的 GNU Build ID、API 版本和所需符号都必须匹配。其他构建请显式使用 CLI。`native_available(path)` 可在初始化前检查加载条件，详见[运行时加载](https://github.com/Moloch0/Submitpp/blob/main/docs/api.md#native-运行时加载)。

```cpp
auto transport = submitpp::native("/opt/gridview/slurm/lib/libslurm.so.36");
```

Native 只实现当前支持的资源选项，不运行 `sbatch` 客户端插件。集群要求通过登录节点或指定命令提交时选择 CLI。程序不会在提交失败时自动切换通道。两种方式均由批处理脚本 `exec` 启动 Worker，无需 `srun`。

[完整示例](https://github.com/Moloch0/Submitpp/blob/main/examples/square.cpp) 每次执行以下任一命令都会提交一个含两个元素的数组，每个元素申请 1 CPU、256 MiB、2 分钟。

```sh
LD_LIBRARY_PATH=/opt/gridview/slurm/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH} build/submitpp-example ./jobs normal native
build/submitpp-example ./jobs normal "$HOME/.local/libexec/slurm-command-proxy"
```

## 查阅

- [公共 API 与故障处理](https://github.com/Moloch0/Submitpp/blob/main/docs/api.md)
- [实现与依赖关系](https://github.com/Moloch0/Submitpp/blob/main/docs/architecture.md)
- [文件协议与生命周期](https://github.com/Moloch0/Submitpp/blob/main/docs/protocol.md)
- [离线与真实集群验证记录](https://github.com/Moloch0/Submitpp/blob/main/docs/verification.md)

## 版本与发布

发布标签采用北京时间的 `vYYYY.M.D`，同日后续版本依次追加 `.1`、`.2`。在准备发布的干净提交上执行以下命令，最后一步会触发正式 PyPI 发布。

```sh
git fetch origin --tags
version=$(python tools/calver.py)
git tag "v$version"
python -m build
git push origin "v$version"
```

`setuptools-scm` 从标签生成版本，源码包保留该版本。GitHub Actions 只在 PyPI 明确返回该版本不存在时构建，上传后核验文件名、大小与 SHA256。直接构建 C++ 时优先读取源码包元数据或当前提交的发布标签，无版本信息时使用 `0.0.0`，可通过 `-DSUBMITPP_VERSION=...` 指定。

## 许可与致谢

Submit++ 按 [Apache License 2.0](https://github.com/Moloch0/Submitpp/blob/main/LICENSE) 发布。感谢 Facebook 及各位贡献者开发的 [Submitit](https://github.com/facebookincubator/submitit)。Submitit 采用 MIT 许可，Submit++ 的发行包不包含其源码。详见 [NOTICE](https://github.com/Moloch0/Submitpp/blob/main/NOTICE)。
