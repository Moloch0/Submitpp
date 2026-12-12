# Submit++ 验证记录

## 0.5.0 动态加载验证

2026 年 12 月 12 日在 `comput60` 完成。普通构建使用已生成的 `src/abi36.hpp`。构建机已安装站点 SDK，验证时用前置报错头文件屏蔽 Slurm 头文件，忽略站点前缀，并在静态构建时禁用 Slurm 包查找。ABI 维护工具另用站点 SDK 生成候选文件，逐字节比较一致。

- 静态 Release 和共享库构建的 `submitpp.offline` 均通过（各 1/1）。`readelf` 确认共享库和静态链接 Submit++ 的验证程序均没有 `libslurm` 动态链接依赖。
- 将静态安装树移动至新前缀，独立消费者通过 `find_package(SubmitPP 0.5 CONFIG REQUIRED)` 与 `SubmitPP::submitpp` 编译链接。系统默认路径找不到站点库时，CLI 构造成功，`native_available()` 为 false，`native()` 抛出 `ConfigurationError`。显式路径探测、初始化及多次复用通过。
- Native 通过 `LD_LIBRARY_PATH` 找到本机 GridView 20.11.8。只读恢复 0.2 的集合 2256052、2256053，结果为 0、1、4。下表中本轮三次物理提交使用 `normal` 分区，每个元素申请 1 CPU、256 MiB、2 分钟。终态另用 `sacct` 复核。

| 物理提交 | 操作 | 结果 |
|---|---|---|
| 2256106、2256107 | 动态加载 Native，拆分为 2+1 | 三个元素均为 COMPLETED，返回 0、1、4 |
| 2256109 | 动态加载 Native，整数组取消 | 两个元素均为 CANCELLED |

`submitpp-live` 需要启用 `SUBMITPP_TESTS` 后单独构建。以下准备命令不会提交作业。下文使用 Native 的历史命令在此站点需要先设置动态库搜索路径。

```sh
cmake --build build --target submitpp-live
export LD_LIBRARY_PATH=/opt/gridview/slurm/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
```

## 0.4.0 验证

2026 年 12 月 12 日在 `comput60` 验证，纯 CLI Release 和启用 Native 的构建均通过唯一的 `submitpp.offline`（各 1/1）。共用原有场景检查慢查询截止时间与缓存、跨数组完成交付、提交前通知与中止、集合刷新次数、Worker 身份和异常上下文。

真实集群使用 `normal` 分区，每个元素申请 1 CPU、256 MiB、2 分钟。共 3 次物理提交，5 个元素的终态均经 `sacct` 复核。

| 物理提交 | 路径 | 结果 |
|---|---|---|
| 2256087、2256088 | Native 提交，CLI 跨进程恢复 | 提交前通知的集合目录与返回目录相同。三个元素拆为 2+1，Worker 核验任务和集合身份，集合刷新后均为 COMPLETED，两次读取均得到 0、1、4 |
| 2256090 | CLI 整组取消 | 两个元素均为 CANCELLED |

另用 0.4 客户端通过 CLI 只读恢复 0.2 的集合（2256052、2256053），三个元素均为 COMPLETED，按输入顺序读取到 0、1、4。已完成 Native 构建的 CMake 安装。

## 0.3.0 验证

合并后只保留 `submitpp.offline` 一个 CTest 入口，纯 CLI Release 和启用 Native 的构建均通过（各 1/1）。真实集群工具不参与默认构建。

### 合并前的验证记录

2026 年 12 月 12 日在 `comput60` 完成离线验证。本轮没有提交真实 Slurm 作业。纯 CLI Release 构建 7/7 通过，启用 Native 的构建 8/8 通过。Native 额外使用 `native_status.hpp` 的生产转换函数处理合成记录，覆盖标志优先级、区间合并、同一来源冲突、历史记录优先级及单元素身份核验，未调用真实控制器或 SlurmDB。

先在 0.2 上复现四个失败用例，再用相同场景验证修复。

| 用例 | 0.2 观察 | 0.3 结果 |
|---|---|---|
| `conflict` | 同次查询范围和元素记录相互覆盖 | 两种排列均抛出 `ProtocolError`，相同记录可合并 |
| `cancel` | 缺失的相邻元素触发历史查询失败 | 只取消已确认的目标，无历史查询 |
| `sibling` | 相邻元素的旧终态与新记录冲突阻断取消 | 目标成功取消，已确认的相邻终态保持不变 |
| `stale` | 仅有历史 RUNNING 时未报错 | 等待在宽限期后抛出 `UnknownJobState`，快照保留来源，后续可重新确认终态 |

新增覆盖还包括单作业和数组重复行、超时及查询异常后的限时消费、3 秒轮询间隔下 20 毫秒宽限期、独立配置 `accounting_grace`、登记失败和部分提交的离线检查、提交前容量检查、临时任务名编译约束及远端异常字段。容量检查使用超过向量容量的范围，未模拟进程内存完全耗尽。

两套安装包分别通过 `find_package(SubmitPP 0.3 CONFIG REQUIRED)` 编译独立消费者。读取 0.1 记录 2256032，重放下标 1 得到 16。配置不可用的调度命令目录后，仍可离线检查 0.2 集合并重建三个句柄，最后一项为 `2256053_0`，原始下标 2。这项检查没有查询远端状态或重新执行集合。

## 0.2.0 验证

2026 年 12 月 12 日，`comput60`，GridView Slurm 20.11.8。纯 CLI Release 和带 Native 的警告检查构建均通过 `submitpp.offline`。两个安装目录分别由独立 CMake 工程通过 `find_package(SubmitPP 0.2 CONFIG REQUIRED)` 编译，再重放 0.1 输入，得到 16。

新增离线覆盖包括 `input_range` 及句柄构造约束、跨数组下标和子集恢复、滞后的集合摘要、登记失败后凭已确认 ID 恢复、重叠范围和错误身份拒绝、编码失败与未知提交、Worker 环境与重放隔离、按物理数组查询计数、特殊状态与显式刷新、历史记录不能授权取消、整组部分取消失败及结构化执行异常。测试使用私有命令目录，未向真实集群注入故障。

本轮真实作业使用 `normal` 分区，每个元素申请 1 CPU、256 MiB、2 分钟。7 次物理提交，共 12 个执行单元，均已通过 `sacct` 复查终态。

| 物理提交 | 路径 | 验证结果 |
|---|---|---|
| 2256052、2256053 | Native 提交，CLI 跨进程恢复 | 3 个输入拆为 2+1，Worker 检查环境及原始下标，全部 COMPLETED，两次均得到 0、1、4 |
| 2256055、2256062 | CLI | 两次整数组取消，各 2 个元素均 CANCELLED |
| 2256057、2256061 | Native | 两次整数组取消，各 2 个元素均 CANCELLED |
| 2256060 | Native | 单作业 COMPLETED，返回 18 |

还通过 Native 和 CLI 分别恢复旧记录 2256032_1 和 2256030_0，得到 16 和 9。以下 `group` 和 `cancel` 命令会创建真实数组，`recover` 只读已有目录。最后一个参数可选，指定时使用该目录中的 CLI 命令，否则使用 Native。

```sh
build/tests/submitpp-live group ./jobs normal
build/tests/submitpp-live recover ./jobs/groups/GROUP_ID normal "$HOME/.local/libexec/slurm-command-proxy"
build/tests/submitpp-live cancel ./jobs normal
```

## 0.1 首版记录

2026 年 12 月 12 日在 `comput60` 构建，使用 GCC 14.2、CMake 4.5.1、nlohmann_json 3.11.3、zlib 1.3.2 和 GridView Slurm 20.11.8。以下记录验证功能，未测量相对 Submitit 的性能。

## 离线验证

纯 CLI 的 Release 构建与启用原生客户端的构建均通过 `submitpp.offline`。测试使用临时目录中的模拟命令，直接启动真实的 C++ Worker。覆盖空输入、多数组拆分、单个和多个参数、结构体、无参数与 void、结果顺序、缓存、取消、超时、错误记录、无效参数、身份与版本不匹配、汇总数组状态、损坏输入和结果、部分提交失败与重放。两种安装树均已由独立 CMake 工程通过 `find_package` 编译应用并重放结果。

## 真实集群验证

每个元素申请 1 CPU、256 MiB、2 分钟，分区为 `normal`。共四次提交，七个执行单元。以下终态取自 `sacct`。

| 作业 | 路径 | 预期行为 | 观察结果 |
|---|---|---|---|
| 2256030_0、2256030_1 | 现有登录节点命令代理 | 数组求平方 | 两项 COMPLETED，结果 9、16 |
| 2256032_0、2256032_1 | libslurm | 数组求平方 | 两项 COMPLETED，结果 9、16 |
| 2256034 | libslurm | 单作业两参数相加 | COMPLETED，结果 18 |
| 2256035_0 | libslurm | 主动抛出用户异常 | FAILED，客户端收到带原始消息的 RemoteTaskError |
| 2256035_1 | libslurm | 仅取消该元素 | CANCELLED，客户端收到 JobCanceled |

另一个进程读取已登记的数组目录，成功恢复两个数组的结果。控制器清除 2256030 的记录后，原生客户端仍能通过 SlurmDB 查到历史并读取结果。复核时所有测试作业均已结束。

## 手动重复验证

请先按本文开头的说明构建 `submitpp-live`。以下前两条命令会创建真实作业。第二条将有意产生 FAILED 和 CANCELLED 各一项。

```sh
build/tests/submitpp-live submit ./jobs normal
build/tests/submitpp-live failure ./jobs normal
```

对于 `submitpp-example` 创建的平方数组，以下命令只读取历史记录和结果，不会提交新作业。

```sh
build/tests/submitpp-live restore /shared/jobs/EXECUTION_ID 0
```
