# Submit++ 公共接口

只需包含 `<submitpp/submitpp.hpp>`。以下片段沿用 README 的 `sum` 和 `slurm`。

## Native 运行时加载

`submitpp::native()` 在调用时解析 `libslurm.so.36`。非标准目录可显式传入 `submitpp::native(path)`，例如 `submitpp::native("/opt/gridview/slurm/lib/libslurm.so.36")`。只使用可信站点库。CLI、离线检查和 Worker 分发本身不会加载 Slurm。请先处理 `is_worker()` 分支，再构造 Native 客户端。

`submitpp::native_available()` 和 `submitpp::native_available(path)` 返回 `bool`，检查平台、加载条件、Build ID、API 版本及所有必需符号。探测会打开动态库，不调用 `slurm_init()`，不访问控制器。返回 true 不保证站点配置、插件、认证、控制器或 SlurmDB 正常。实际初始化仍遵循厂商库的行为。

首期支持 Linux x86-64 LP64 上的 GridView 20.11.8，API `0x240000`，GNU Build ID `000e7a4909851f9d7a6c0436fbdcf567c19b6bae`。同一版本重新编译后也可能需要重新核验。库缺失、构建不匹配或符号缺失时，`native()` 抛出 `ConfigurationError`。进程内第一次成功初始化后，后续无参调用复用已选库，传入另一份库会被拒绝。库不会自动切换到 CLI 或重提作业。

## 任务定义

`submitpp::task<function>(name, version)` 把预编译函数与稳定名称、版本关联。版本默认为 1。推荐用字符串字面量作为名称，`Task::name` 借用 `std::string_view`。动态拼接名称时先保存到局部 `std::string`，其存储必须覆盖任务描述的使用期。`task<F>()` 和 `Task<F>` 拒绝直接传入临时 `std::string`，显式构造的视图仍由调用者保证有效。支持自由函数、静态成员函数和可转为函数指针的无捕获 lambda。请在 `main()` 最开始识别 Worker 模式，并用 `run_worker(argc, argv, task1, task2, ...)` 显式登记所有任务。分发时如果同名同版本的任务有多个，运行失败。

参数使用值类型或 `const T&`，返回值使用拥有数据的类型或 `void`。编译期拒绝右值引用、可写左值引用参数和引用返回值，也拒绝直接用裸指针、`std::basic_string_view` 或 `std::span` 作为参数或结果。库不递归分析自定义类型，调用者须保证数据所有权、序列化和跨进程有效性。使用 nlohmann/json 的 `to_json`、`from_json` 或相应宏为结构体提供转换。参数、结果类型或业务语义不兼容时必须递增版本。库不从 C++ 符号名推断版本，也不会自动分发程序和动态库。

## 作业数组

```cpp
std::vector<std::tuple<int,int>> inputs{{1,2}, {3,4}, {5,6}};
auto jobs = slurm.map_array(sum, inputs, {
    .maximum_elements = 1000,
    .parallelism = 32
});
for (const auto& j : submitpp::as_completed(jobs)) {
    std::cout << j.id() << ' ' << j.result() << '\n';
}
auto ordered = jobs.results();  // 3, 7, 11
```

- 单参数任务可以直接传 `std::vector<T>`，多参数使用元组。输入需要提供大小和前向迭代器，空输入不会提交。
- 每条输入对应一个独立的 Slurm array element。`maximum_elements` 默认 1000，超过时按输入顺序分多个数组，每个数组都有独立目录。此值应符合站点限制。`parallelism` 默认为 0，表示省略 `%` 限制。正数上限仅对单个数组生效，多个数组可以并发运行。
- `jobs[i]` 是当前集合中的第 i 项。`job.input_index()` 是本次 `map_array()` 原始输入位置，恢复子集后仍保留原值。`job.index()` 是所在单个数组内的下标，跨数组会重新从 0 开始。`job.id()` 返回单作业 ID 或 `arrayID_index`。
- `jobs.results()` 按输入顺序收集，遇到异常立即抛出，其他作业仍由调用者持有。`void` 任务只检查完成情况。`as_completed()` 按观察到的终态迭代，轮询中同时观察到的结果按输入顺序交付。也可以使用限时接口。

```cpp
using namespace std::chrono_literals;
auto completed = submitpp::as_completed(jobs);
while (!completed.empty()) {
    if (auto job = completed.next_for(1s)) consume(job->result());
    else record_progress();
}
```

`next_for()` 返回 `std::optional<Job<T>>`。超时或已交付全部成员时返回空值。`next_for(0ms)` 只读取已有缓存。超时和查询异常均不消费尚未交付的元素。同步调度查询可能晚于截止时间返回，已观测到的终态留给下次调用。`remaining()` 包含已就绪但尚未交付的成员，`empty()` 在全部交付后为真。

`as_completed()` 优先交付缓存中的终态。轮询时，某个物理数组查询失败或成员超过确认宽限期，仍会在剩余时间内继续检查其他数组。同一份有效快照里已确认的成员也可先交付。发现冲突的快照整体丢弃。当前轮没有可交付成员时才抛出本轮首个错误。后续调用重新检查，已交付的元素不会重复出现。

`CompletedJobs<T>` 是 C++20 单遍 `input_range`。`begin()` 和迭代器递增会阻塞至取出一个成员或集合耗尽，共享 `next_for()` 的消费位置。引用在范围对象存续且未移动时有效，需长期持有句柄时复制 `Job<T>`。

Submit++ 不自动调整执行顺序或合并逻辑任务。可以把外部规划得到的批次视为一个参数传入，此时一个批次共享一个调度、失败和取消单元。

`Job<T>` 和 `JobArray<T>` 可复制、移动，由 `Slurm` 创建。`job.is_array()` 区分数组元素与单作业，单作业的两个下标均为 0。`submission_id()` 是 Slurm 单作业 ID 或数组主 ID。`execution_id()` 是物理执行目录的 UUID，`group_id()` 是集合 UUID。单作业、旧版物理记录和空集合没有集合 ID，以空字符串表示。`jobs.group_directory()` 在没有集合 ID 时返回空路径。

## Worker 环境

用户任务及其运行期间的辅助线程可调用 `submitpp::worker_environment()` 取得 `WorkerEnvironment` 副本。任务执行之外调用会抛出 `ConfigurationError`。

| 成员 | 含义 |
|---|---|
| `directory`、`execution_id`、`input_index` | 物理目录、执行 UUID 和原始输入下标，重放时仍可用 |
| `group_id` | 集合 UUID，单作业或旧记录没有集合时为空 |
| `task_name`、`task_version` | 注册的任务名和版本 |
| `input_offset`、`submission_count` | 当前物理提交的原始输入起点和元素数，单作业分别为 0 和 1。以上清单字段重放时同样可用 |
| `job_id` | 可选的 `SLURM_JOB_ID`，数组中可能是元素的实际数字 ID |
| `array_job_id`、`array_index` | 可选的数组主 ID 和数组内下标 |
| `cpus_per_task` | 可选的 `SLURM_CPUS_PER_TASK`。Native 提交时根据申请值设置此变量，不能据此推断实际 CPU affinity |
| `replay` | 本机重放时为 true，此时所有 Slurm 可选字段为空，忽略调用进程继承的 Slurm 环境 |

## 等待和结果

`job.wait_for()`、`jobs.wait_for()` 和 `next_for()` 共享观察截止时间语义。先检查缓存，非正时长只读缓存。同步查询无法中断，实际耗时可能超过时限。到期后才观察到的终态会保留在缓存里，本次调用不计入成功，下一次即使传入 `0ms` 也可取到。整组等待要求所有成员均已确认。

| 调用 | 语义 |
|---|---|
| `job.state()` | 按共享缓存获取 `State`，可能为 `unknown` |
| `job.status()` | 获取 `JobStatus`，包含简化状态、原始状态、可选退出码及信号、原因和来源 |
| `job.refresh()` | 跳过轮询间隔，主动查询并返回 `JobStatus`。历史记录过期时保留已确认的终态，终态冲突时报错 |
| `job.done()` | 调度器已经给出终态，包括失败和取消 |
| `job.wait()` | 等待可确认的调度终态 |
| `job.wait_for(duration)` | 到期返回 false，不取消作业。零时长只检查缓存。已发出的同步 Slurm 查询仍需返回，实际耗时可能更长 |
| `job.result()` | 等待终态，验证和读取结果。重复调用会重新读文件 |
| `job.cancel()` | 刷新身份及状态，然后请求取消单个作业或数组元素。需要另行等待最终状态 |
| `job.submission()` | 按值返回所属物理提交的 `Submission`，数组元素另存 `index()` 才能精确恢复单项 |
| `job.directory()` | 持久化运行目录 |
| `job.stdout_path()`、`job.stderr_path()` | 对应元素的标准输出、错误日志路径 |

`JobStatus::source` 为 `StatusSource::controller`、`accounting` 或 `unknown`。`raw_state` 保留 CLI 状态文本，Native 提供按标志优先级选出的状态名。`reason` 缺失时为空字符串。`SPECIAL_EXIT`、`RESV_DEL_HOLD` 和重新排队归入 `pending`，`SIGNALING` 按活动中处理，`STAGE_OUT` 归入 `completing`。这些状态不会缓存为终态。

| 集合调用 | 语义 |
|---|---|
| `jobs.submissions()` | 返回按输入范围排序的 `std::vector<Submission>` 副本 |
| `jobs.states()` | 按当前集合顺序返回状态，允许 `unknown` |
| `jobs.statuses()` | 按当前集合顺序返回 `std::vector<JobStatus>`，使用共享缓存 |
| `jobs.refresh()` | 每个物理数组强制查询一次，含已结束数组，返回同样顺序的详细状态。缺失的实时记录可能触发历史补查 |
| `jobs.done()` | 所有成员均已确认终态，包括失败、取消和超时 |
| `jobs.wait()` | 等待全部终态，不读取结果，不传播业务异常 |
| `jobs.wait_for(duration)` | 整组共享一个截止时间，过期后只使用缓存，不再发起新的物理查询。一次同步查询仍可能超时返回 |
| `jobs.cancel()` | 每个完整物理数组按主 ID 尝试取消，逐组收集报告，一个数组失败不妨碍后续数组 |
| `jobs.results()` | 按当前集合顺序读取，遇到第一个结果异常即抛出，不取消其余作业 |

空集合的 `done()`、`wait_for()` 为真，`wait()` 立即返回，`cancel()` 返回空报告。`CancellationReport` 的 `requested` 和 `already_finished` 包含物理提交记录，`failures` 的每项有 `submission` 和 `message`。只有实时调度器核实过的活动记录可以触发取消。请求送达后可继续 `wait()` 确认最终状态。`job.cancel()` 仅操作单个作业或元素，返回 `CancelResult::requested` 或 `CancelResult::already_finished`，失败抛出 `CancellationError`。单元素查询只要求目标元素的历史补查，不会因为其他数组元素缺少历史而阻断取消。

`slurm.options()` 只读返回已校验的配置。`SlurmOptions` 默认 `folder="submitpp-jobs"`、`cpus_per_task=1`、`memory_mb=0`（使用站点默认）、`time_limit=60min`。可设置 `partition`、`account`、`qos` 和 `executable`。空的 `executable` 解析为当前 Linux 进程的 `/proc/self/exe`。默认轮询间隔 `poll_interval=3s`，状态持续未知超过 `unknown_grace=120s` 后，等待、获取结果和完成迭代抛出 `UnknownJobState`。如果控制器缺少记录而 accounting 只有非终态，使用 `accounting_grace`，未设置时采用 `unknown_grace` 的时长。两种情形独立计时，控制器重新确认活动或获得终态后清零。宽限期结束时等待接口抛出 `UnknownJobState`，普通查询保留最后观测的状态与来源，可调用 `refresh()` 重新确认。终态已知但结果尚不可见时，`result_grace=10s` 控制额外等待。时间间隔都可用毫秒配置。

## 首次提交前登记身份

可在构造 `Slurm` 时设置 `SlurmOptions::on_prepared`。例如，应用提供 `save_reference`，把目录与业务执行记录一起持久化。

```cpp
submitpp::SlurmOptions options;
options.on_prepared = [](const submitpp::SubmissionInfo& info) {
    save_reference(info.group_id.empty() ? info.directory : info.group_directory);
};
submitpp::Slurm client(options);
```

- 非空 `map_array()` 在集合计划发布后、首次输入编码前同步调用一次。`group_id`、`group_directory`、`total_count` 可用，可立即调用 `inspect_group()`。此时 `execution_id` 和 `directory` 为空。
- `submit()` 在输入、清单和 `submitting` 登记发布后同步调用一次。`execution_id`、`directory` 可用，`total_count` 为 1，集合字段为空。此时尚未取得 Slurm ID。
- 回调返回后才允许向 Slurm 提交。回调抛错会产生 `SubmissionError`，阶段为 `preparation`，结果为 `not_submitted`，已提交列表为空。回调收到的引用只在调用期间有效。空输入、检查、恢复和重放不调用回调。
- 外部记录和提交目录没有跨系统事务。进程意外退出后，按保存的路径检查记录，未确认的 `submitting` 和 `unknown` 仍需核实。

## 持久化记录检查

```cpp
auto group = submitpp::inspect_group(group_directory);
if (group.complete()) {
    auto jobs = slurm.restore_group(sum, group_directory);
} else if (!group.confirmed_submissions().empty()) {
    auto jobs = slurm.restore_array(sum, group.confirmed_submissions());
}
```

`inspect_submission()` 和 `inspect_group()` 只读取本地清单与物理目录，不访问 Slurm，也不提交、取消或猜测未知状态。`SubmissionGroup::complete()` 表示所有记录都为 `submitted`。`ambiguous()` 表示存在 `submitting` 或 `unknown`。`confirmed_submissions()` 只返回已确认的物理提交，因此可以在提交进程崩溃后接管已经确认的部分。每个 `SubmissionRecord` 提供 `submission`、`state`、`task_name` 和 `task_version`。`submission.id` 仅在 `submitted` 时可用。

`restore_group()` 继续要求完整集合。物理登记已确认时按需查询调度器，只有集合摘要存有 ID 时立即向调度器核实身份。`inspect_group()` 不会把计划项、明确拒绝或未提交项解释为已提交，也不会将未知项解释为失败。

## 恢复与重放

```cpp
auto restored = slurm.restore(sum, directory, index);
auto value = restored.result();
auto physical = slurm.restore_array(sum, directory);
auto parts = physical.submissions();
auto element = slurm.restore(sum, parts.front(), 0);
auto subset = slurm.restore_array(sum, parts);
auto complete = slurm.restore_group(sum, physical.group_directory());
```

以上适用于 0.2 至 0.5 的数组目录。单作业只使用 `restore`。物理目录恢复读取 `submission.json` 的已确认 ID，调度状态按需查询。显式传入 `Submission` 会额外查询调度器，校验作业名和范围，可用于接管已取得 ID 但本地登记失败的提交。`restore_array` 接受来自同一次调用的完整物理提交列表，可只恢复其中几组，按输入偏移排序。`restore_group` 读取集合目录，校验完整覆盖和已确认的登记信息，拒绝部分成功的集合。0.1 旧目录可以恢复单项或单个物理数组。

`restore` 需要原始的任务名称、版本、运行目录和可选数组下标。恢复程序应连接同一集群。它读取已经确认的提交记录并重新查询调度器，无法确认身份时不会自动重提。调度历史完全过期后仅凭结果文件无法恢复调度器终态。

```sh
./app --submitpp-replay /shared/jobs/EXECUTION_ID 0
```

重放会再次调用用户函数，并将结果以 JSON 输出到标准输出。它不修改 Submit++ 的结果文件，也不发出调度请求。用户函数产生的外部副作用仍会重新发生。

## 错误与所有权

`Job` 析构、遍历中断、等待超时都不会自动取消作业。调用者负责管理远端工作和清理运行目录。

`SubmissionError` 的 `submitted` 保存已确认的物理提交，`failed_array_index` 从 0 开始，`directory` 和 `group_directory` 指向出错位置和集合。`stage` 区分 `preparation`、`encoding`、`dispatch`、`registration`。`outcome` 仅描述出错的那一组。`ambiguous` 兼容旧调用方，仅在 `unknown` 时为真。

| `SubmissionOutcome` | 含义 |
|---|---|
| `not_submitted` | 准备、编码或启动命令失败，尚未送达调度器 |
| `rejected` | 收到可识别的明确拒绝 |
| `unknown` | 通信中断、无法解析答复或无法判断的命令失败。请先查证，不要自动重提 |
| `accepted` | 已取得合法 ID，后续登记或构造失败。该项也在 `submitted` 内 |

`Submission` 字段为 `id`、`directory`、`count`、`input_offset`、`execution_id`、`is_array` 和 `group_id`。对 `map_array()` 的部分提交，可用 `slurm.restore_array(sum, error.submitted)` 接管已确认的数组。输入总数、执行 ID 和计划范围可从集合清单读取。库不会自动重提或回滚早先提交。

查询和取消错误可直接定位到出错作业。

| 异常 | 可用信息 |
|---|---|
| `QueryError` | `submission()` 返回查询失败的物理提交 |
| `UnknownJobState` | `job_id()`、`directory()`、`input_index()`、`last_status()` 返回目标身份和最后一次状态快照 |
| `CancellationError` | `job_id()`、`directory()` 和 `submission()` 返回取消目标及所属物理提交 |

远端业务异常 `RemoteTaskError` 提供 `job_id()`、`directory()` 和 `remote_message()`。`JobExecutionError` 提供 `job_id()`、`state()`、`directory()`，子类包括 `JobCanceled`、`JobTimeout`、`NodeFailure`、`OutOfMemory`、`JobPreempted`。结果损坏、身份冲突或成功作业缺少结果会报告 `ProtocolError`。

## 版本兼容

0.4 修改了公共结构体和异常类型的布局，升级时需要重新编译并链接客户端和 Worker。0.5 统一导出 `SubmitPP::submitpp`，不再导出 `SubmitPP::slurm_native`。公开发行版本使用 CalVer，`find_package(SubmitPP CONFIG REQUIRED)` 适用于直接安装和 PyPI SDK。指定版本时按最低版本匹配，使用 `EXACT` 可锁定发布版本。日期不表示 ABI 兼容性。持久化协议仍为 `submitpp/1` 和 `submitpp-group/1`。恢复或重放旧作业仍须提供匹配的任务名称、版本和编解码规则。
