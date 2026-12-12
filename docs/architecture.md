# Submit++ 实现边界

Submit++ 的 C++20 作业模型受到 [Submitit](https://github.com/facebookincubator/submitit) 启发。Python 包负责分发 C++ 源码和定位 CMake 配置，作业执行无需 Python。

## 从提交到执行

```text
Slurm::submit / map_array
  └─ Slurm::launch
       ├─ 数组预分配执行 ID，发布集合计划
       ├─ 建立私有目录，编码参数，发布 manifest
       ├─ 写入 submitting 记录
       ├─ Transport::submit
       │   ├─ cli     → sbatch --parsable → Slurm
       │   └─ native  → libslurm → Slurm
       └─ 登记 Slurm ID → 更新集合清单 → Job<T> / JobArray<T>

Slurm batch script
  └─ exec application --submitpp-worker DIR INDEX
       └─ run_worker → 读取一条输入 → 调用已注册函数 → 发布结果

Job<T>::result
  └─ 共享状态查询 → 调度终态 → 校验对应结果 → T 或异常
```

| 实现 | 责任 |
|---|---|
| `include/submitpp/task.hpp` | 描述任务签名、转换输入类型、调用用户函数、生成 Worker 入口表 |
| `include/submitpp/submitpp.hpp` | 类型化提交、句柄、按输入顺序或观察完成顺序消费结果 |
| `src/submission.cpp` | 配置、数组拆分、集合预登记、提交与恢复 |
| `src/slurm.cpp` | 公共状态分类、缓存、等待、取消和结果裁决 |
| `src/protocol.cpp` | 索引文件、消息编码、身份检查、Worker 和结果发布 |
| `src/cli.cpp` | 通过独立 argv 调用 Slurm 命令，解析输出 |
| `src/native_status.hpp` | 将 Slurm 状态标志与数组记录转换成共享快照 |
| `src/abi36.hpp` | 由维护工具生成的 ABI 36 字段、常量及布局检查 |
| `src/native_loader.cpp`、`src/native_loader.hpp` | 运行时验证、解析函数表和管理进程级客户端 |
| `src/native.cpp` | 访问 libslurm 和 SlurmDB，管理调用期间的内存与 C 资源 |

## 可替换的 Slurm 访问方式

`SubmitPP::submitpp` 包含核心、CLI 和运行时加载的 Native。构建图只依赖 nlohmann_json、ZLIB、Threads 和系统动态加载接口。CLI 使用显式命令目录或 `PATH`，支持只传文件路径和参数的登录节点代理，不要求代理传送标准输入。CLI 模式下 `job.sh` 只包含 Worker 启动命令，资源选项由 `sbatch` 参数提供。Native 通过内存脚本和作业描述提交。

原生客户端通过进程内共享对象初始化 Slurm，使用互斥锁串行化 C API 调用。它继承提交进程的环境，排除 `SLURM_`、`SBATCH_`、`SPANK_` 前缀后显式设置申请的 CPU 数和提交目录。CLI 路径遵循站点命令环境，使用代理时取决于代理所在节点。两条路径都要求 Worker、动态库和数据在计算节点可见。

每次提交产生一个独立的状态缓存，同一数组的 Job 共用它。`state()`、`done()` 和等待函数按需查询，不创建后台线程。Native 按作业 ID 调用 `slurm_load_job`，活动记录中缺失的元素从 SlurmDB 补查。CLI 用 `squeue -r -t all` 查询实时状态，缺失的元素用 `sacct` 补查。实时记录即使带有未知状态，也不会被历史记录覆盖。同一来源对同一元素产生互相冲突的记录时，快照会被标记为冲突并拒绝用于当前操作。单元素刷新和取消只要求目标元素完成历史补查。按 ID 和唯一作业名匹配，忽略无关记录。定期轮询以数组为粒度，多个独立数组单独查询。

`Job<R>` 通过组合持有内部句柄，`JobArray<R>` 保存按输入范围排序的完整物理提交和对应元素。构造由 `Slurm` 控制。`map_array()` 在首次提交前按原始输入数量预留所有元素句柄空间。回填时只移动已分配的容器和复制共享指针。`Run` 构造及登记仍在提交异常处理范围内。一次集合轮询对每个未完成且缓存到期的物理提交最多调用一次 Transport 查询。按观察顺序迭代与集合等待共享这些缓存。取消前另取实时快照，逐个检查活动元素来源，只有完整物理数组才能使用主 ID 取消。身份核实和取消是两个调度器调用，中间仍可能发生状态变化。

## Native ABI 维护

加载器先局部打开指定库，从已加载对象的 ELF 注记检查 GNU Build ID，核对 API 版本和必需符号。初始化前将已核验的同一对象提升到全局符号范围，供站点认证和 accounting 插件解析。不会通过 CLI 探测版本。应用应避免在进程中混用不同版本的 Slurm 库。

只有维护 ABI 时才需要开发头文件。以下命令用站点 SDK 重新生成候选文件并比较，不会修改正式源码。`Slurm_ROOT` 在这里是命令行环境变量。

```sh
c++ -std=c++20 -I"$Slurm_ROOT/include" dev/generate_abi36.cpp -o build/generate-abi36
build/generate-abi36 > build/abi36.hpp
cmp src/abi36.hpp build/abi36.hpp
readelf -n "$Slurm_ROOT/lib/libslurm.so.36"
```

更新支持范围前应复核函数签名、布局、常量、插件和实际集群行为。仅凭相同 SONAME 或 API 版本不能添加新的 Build ID。生成器和厂商 SDK 都不参与用户构建。

## 范围

- 固定单节点、单进程，可申请多 CPU。作业内部可自由使用其他并行库。
- `map_array` 不分配成本、不合并输入。已知成本和资源需求的用户可先在外部对任务分组。
- 关闭自动重排队。没有自动重试、Checkpoint、常驻 Worker、多节点启动、GPU 参数管理或跨数组总资源预算。
- Slurm 的 CLI 插件、控制器插件和厂商 C API 可能有不同的配置要求。使用 Native 前应确认站点支持。
- `wait_for` 和 `next_for` 先读缓存，再按共享截止时间轮询。超过截止时间返回的同步命令或 RPC 仍会更新缓存，结果下次可见。完成迭代按物理数组轮换查询起点，先交付可确认终态，当前轮无可交付项时才报告查询异常。等待唤醒点取轮询时间、未知宽限期和 accounting 非终态确认宽限期的最早值。CLI 模式的命令超时由命令自身和站点代理控制。
