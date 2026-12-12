# 文件协议 submitpp/1 与 submitpp-group/1

## 每次提交的存储

单作业和每个独立数组各占一个目录。目录名为 128 位随机标识的小写十六进制文本，创建权限为 `0700`。数组拆分后的 `input_offset` 标明该数组在原始输入中的起点。

```text
<folder>/<execution-id>/
  manifest.json
  input.bin
  input.idx
  submission.json
  job.sh                    # 仅 CLI
  logs/<index>.out
  logs/<index>.err
  results/<index>/current.json
  results/<index>/<attempt-id>.bin
```

`manifest.json` 包含协议标识、执行 ID、任务名称和版本、元素数、是否数组、程序路径和资源描述。0.2 新增 `input_offset`、`account`、`qos`、`requested_parallelism`，数组另存 `group_id`。`submission.json` 存储 `execution`、`state`、`id`、`input_offset`、提交前的 Unix 秒数 `submission_time` 和可选的 `group_id`。0.1 目录只从物理登记读取偏移，不推断集合身份。单作业的下标为 0。数组通过 `SLURM_ARRAY_TASK_ID` 定位输入。Slurm 作业身份使用数组主 ID 加数组下标，不能按元素实际 Job ID 的大小推算下标。

## 编码

`input.idx` 每条 24 字节，由 3 个小端 uint64 组成，依次为 `input.bin` 中的偏移、字节数和 CRC32。`input.bin` 顺序写入 MessagePack 对象，每条含 `identity` 和 `args`。身份字段为 `protocol`、`execution`、`task`、`version`、`index`。`args` 始终是数组，零参数时为 `[]`。Worker 读取索引后仅加载一个输入帧。

每次启动生成新的 `attempt-id`，先发布 `current.json` 标记本次尝试，再执行函数。结果文件前 16 字节是两个小端 uint64，分别表示后续 MessagePack 帧的字节数和 CRC32。帧含 `identity`、`job`、`attempt`、`status`，成功时写 `value`，失败时写 `error`。`status` 取 `success`、`error` 或 `protocol_error`。CRC32 用于检测意外损坏，调用方只能使用可信的作业目录。

编解码通过 nlohmann/json 的数据模型，适合参数和中小型结果。大数据建议传递共享文件路径和区间。用户自定义类型的编码规则由应用维护。`task` 和 `version` 是用户声明，不包含自动生成的程序指纹。

## 发布顺序

1. 创建目录，完成并关闭输入数据与索引，原子重命名发布清单。
2. 发布 `submitting` 记录，向调度器提交一次。Worker 可立即读取清单，无需等待客户端登记 Slurm ID。
3. 取得有效 ID 后发布 `submitted`，保存 ID 和 `input_offset`。明确未发出时记为 `not_submitted`，调度器明确拒绝时记为 `rejected`，无法确定结果时记为 `unknown`。进程异常退出可能留下 `submitting`，需按未知处理。
4. Worker 先发布尝试标记，再通过同目录临时文件和重命名发布完整结果。成功返回 0，用户异常或可编码的协议失败返回 1，外层初始化或写入失败返回 2。
5. 调用方确认调度器终态，再读取结果，并核对尝试标记在读取前后一致。调度成功且身份、长度、校验与内容均有效时才返回值。调度失败且含远端异常记录时保留异常信息。调度器报告取消、超时或节点故障时优先报告该终态。

文件系统应支持共享可见和同目录原子重命名。库未对目录或数据执行断电持久化保证。终态在句柄生命周期内会被缓存，默认请求 `no-requeue`，不支持在句柄已观察到终态后由管理员手动重新排队，也不提供恰好执行一次的保证。重放仅把结果打印到标准输出，不覆盖正式结果。

## 集合协议 submitpp-group/1

每次非空 `map_array()` 创建 `<folder>/groups/<group-id>/submissions.json`。物理目录仍位于 `<folder>/<execution-id>`。集合与物理清单通过 UUID 关联，移动完整目录树时应保持相对结构。

```json
{
  "protocol": "submitpp-group/1",
  "group_id": "0123456789abcdef0123456789abcdef",
  "task": "add",
  "version": 1,
  "total_count": 3,
  "submissions": [
    {"execution":"11111111111111111111111111111111","input_offset":0,"count":2,"state":"submitted","id":"100"},
    {"execution":"22222222222222222222222222222222","input_offset":2,"count":1,"state":"planned","id":""}
  ]
}
```

首次远端提交前写入全部 `planned` 项及各自的执行 ID 和输入范围。每次提交前先写物理 `submitting`，再更新集合。取得合法 ID 后先保留内存中的 `Submission`，再写物理 `submitted`，最后更新集合。故障时尽力更新集合状态。每份文件独立原子替换，集合和物理登记之间没有跨文件事务。上例第二项还未确认，整组恢复会失败。

`restore_group` 要求任务名称和版本一致，计划按原始输入连续覆盖 `[0,total_count)`，物理执行 ID 和 Slurm 主 ID 唯一，并逐项核对物理目录。集合摘要可能滞后于物理登记。若只有集合或显式 `Submission` 给出合法 ID，库向调度器核实唯一名称、主 ID 和各元素范围。已确认记录冲突、范围不符或身份无法证实时拒绝接管。恢复只读，不改写清单，不自动重提。

`submitting` 或 `unknown` 缺乏已确认 ID 时无法推断调度器是否接受。请按 `spp-<execution-id>` 和提交时间核查同一集群，确认后可用完整 `Submission` 恢复。`planned` 仅说明提交计划，后续项可能还没有输入文件。部分恢复使用显式记录列表，允许输入区间之间有空缺。

## 只读检查与部分恢复

0.3 至 0.5 继续使用 0.2 的物理文件和集合格式。0.4 的 `on_prepared` 在集合计划发布后或单作业 `submitting` 登记发布后执行。回调抛错时不会提交，库尽力将集合首项或单作业登记更新为 `not_submitted`。`inspect_submission()` 读取物理清单和对应登记。缺少可用登记的执行目录只能报告 `unknown`。`inspect_group()` 还核对清单中的任务、总数、每个区间和执行标识，按计划顺序返回所有记录。尚未开始或编码失败的项可以没有物理清单。登记中存在互相矛盾的确定结果、不同的已确认 ID 或重叠区间时抛出 `ProtocolError`。

| `SubmissionState` | 检查含义 |
|---|---|
| `planned` | 目前只有计划 |
| `submitting` | 已写提交意图，结果仍需核实 |
| `not_submitted` | 已确定没有发出提交 |
| `rejected` | 已收到明确拒绝 |
| `unknown` | 无法确认是否已接受 |
| `submitted` | 持久化记录中有已确认 ID，作业执行状态仍由调度器提供 |

两种检查都不调用调度器，不更新文件。写入仍在进行时，不同文件可能反映不同时刻，调用方可重新检查。`confirmed_submissions()` 不包含任何未确认项。只恢复部分物理数组时，始终使用原集合中的 `input_offset`。
