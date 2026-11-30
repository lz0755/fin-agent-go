# 离线固定指标作业

本机执行器在已有回放数据库上接收 `POST /v1/jobs`。它读取归档数据集，在一次性容器内计算 M3-T01 的三个指标。前端和研究进程只需要访问执行器的 Unix socket。[固定指标与预热规则](fixed-indicators.md) · [M1 归档格式](data-contracts.md)

## 启动与提交

使用 README 的回放数据库、`FIN_DATABASE_URL` 和样本导入步骤。`make prepare` 准备固定依赖和镜像，`make build` 生成执行器。运行目录归当前用户所有，权限为 `0700`，生成的 `executor.sock` 为 `0600`。以下命令在仓库根目录、同一用户下运行。[数据库及样本导入](../README.md)

```sh
bin/compute-executor -config deploy/replay.json -runtime-dir ./var/replay/compute
```

另开终端，从回放应用提交已归档的 24 根 BTCUSDT 小时样本。成功时，CLI 输出 `job_id`、`run_id` 和 `indicators`。该样本的 RSI 为 100，布林带中轨为 59990.5。调用方只需访问回放数据库、归档和执行器的私有 socket。

```sh
bin/fin-agent -config deploy/replay.json compute-indicators \
  "$PWD/var/replay/compute/executor.sock" example-1 \
  922d561dc5cdc5389e670e1a64a28e76cde03c8324dfa434eaba8c37bbcded2d
```

直接调用同一接口时，`deadline` 是本次请求的绝对截止时间。成功响应体包含 `job_id` 和 `indicators`。对于已持久登记的成功或失败请求，响应头 `X-Compute-Run-ID` 给出本次运行的编号。接纳前的请求错误没有运行编号。CLI 使用该编号精确查询回执，核验计算已成功、清理已确认、回执结果与本次响应相符，再对照同一归档的时间窗口、行数及已挂载文件哈希。

```sh
deadline=$(date -u -d '+55 seconds' '+%Y-%m-%dT%H:%M:%SZ')
curl --unix-socket ./var/replay/compute/executor.sock --fail-with-body \
  --json "{\"job_id\":\"example-1\",\"dataset_id\":\"922d561dc5cdc5389e670e1a64a28e76cde03c8324dfa434eaba8c37bbcded2d\",\"tool_id\":\"fixed-indicators/v1\",\"parameters\":{},\"deadline\":\"$deadline\"}" \
  http://localhost/v1/jobs
```

| 请求字段 | 规则 |
| --- | --- |
| `job_id` | 1–64 位，首字符为 ASCII 字母或数字，后续也可用下划线和连字符。同一执行器中正在排队或运行的 ID 仅占用一次。完成后重复使用 ID 会再次计算，并分配新的 `run_id`。 |
| `dataset_id` | 64 位小写 SHA-256，以部署配置绑定的 venue 从归档索引查找。 |
| `tool_id` | `fixed-indicators/v1`。 |
| `parameters` | `{}` 使用全部固定值。也可显式写入其中任意一项，示例 `{"rsi_period":14,"annualized":false}`。可选字段和值见结果 Schema。 |
| `deadline` | RFC 3339 时间戳。执行器同时实施 30 秒排队上限与占用执行名额后 30 秒上限，采用较早到期的期限。 |

请求体上限为 4 KiB。缺字段、重复键、大小写别名、未知参数、过期请求、额外路径或镜像选项会得到明确错误。两个计算名额由同一个执行器管理，各作业在取到名额后才读取归档或分配输入文件。生产接口只在本地回放模式运行。[结果 Schema](../internal/analysis/indicators-v1.schema.json)

## 文件与身份

归档层复核原始 JSON 的 SHA-256、来源、标的、周期、截止时间和行数。执行器在新的私有目录中写单个 `bars.parquet`。文件包含十列，时间为 UTC 毫秒的 int64，OHLCV 保留原始十进制字符串。文件元数据记录 `bars-parquet/v1`、原始 DatasetID、来源、标的、周期、截止时间和行数。执行器哈希覆盖完整 Parquet 字节及页脚，只读挂载该文件至 `/input/bars.parquet`。镜像重新计算 SHA-256、检查元数据绑定、列名、类型、行数和解码规模，再运行与 A16 相同的数值程序。

返回的 `dataset_id` 标识原始归档，`input_sha256` 标识此作业实际读取的 Parquet 字节。Go 分别核对两项及数据窗口。A16 开发探针继续读取规范 JSON，探针的两个哈希相同。磁盘输入限 16 MiB，市场数据限 10,000 根。Parquet 解码使用容器内存。

## 执行边界

执行器通过本机 Docker Unix socket 使用准备阶段记录的 image ID。每个作业使用独立 PID 和网络命名空间、`network none`、UID/GID 65532、只读根文件系统、`cap-drop ALL`、`no-new-privileges` 和 Docker 内置 seccomp。资源上限为 1 CPU、1 GiB 内存、0 额外 swap、64 个 PID，以及 128 MiB 的 `/tmp` tmpfs。容器日志驱动为 `none`。执行器在读取 Docker 帧时限制 stdout 为 256 KiB、stderr 为 64 KiB。stderr 内容不会进入结果或错误响应。部署需要能实际执行这些限制的 Docker；缺少 cgroup 委派的 rootless Docker 会返回 `JOB_ISOLATION_UNAVAILABLE`。

| HTTP | 返回的 `error` | 含义 |
| --- | --- | --- |
| 400 / 404 | `INVALID_JOB_REQUEST` / `SNAPSHOT_MISSING` | 请求不符合契约，或当前来源下没有可读归档 |
| 409 / 429 | `JOB_ALREADY_ACTIVE` / `JOB_QUEUE_TIMEOUT` | 作业 ID 正在使用，或等待名额超过期限 |
| 408 | `JOB_TIMED_OUT`、`JOB_CANCELLED` | 绝对截止时间或执行期限已到，或运行已取消 |
| 422 | `SNAPSHOT_CORRUPT`、`JOB_PROCESS_FAILED`、`JOB_OUTPUT_LIMIT`、`JOB_MEMORY_LIMIT`、`INVALID_CONTAINER_STREAM`、`INVALID_INDICATOR_RESULT` | 归档、子进程、输出流或数值结果无效，无可用计算结果 |
| 503 | `JOB_ISOLATION_UNAVAILABLE`、`JOB_CLEANUP_FAILED`、`JOB_RECOVERY_PENDING`、`COMPUTE_UNAVAILABLE` | 缺少资源隔离能力、本次清理未确认、部署正在等待隔离资源复查，或本地服务不可用 |

## 查看、取消与重启

升级已有回放部署时，先用 `bin/fin-agent -config deploy/replay.json migrate` 应用迁移 019 和 020。`calculation_jobs` 保存每次已接纳的运行、原始 DatasetID、镜像身份、截止时间和计算结果。格式不符或提交时已过期的请求在接纳前返回。部署使用固定的 `-runtime-dir` 绝对位置。同一目录由一个执行器持有独占锁，目录位置决定部署的资源归属。输入文件位于其 `inputs/<run_id>` 下。[作业表](../migrations/019_calculation_jobs.sql) · [资源记录迁移](../migrations/020_calculation_resources.sql)

| 私有 Unix socket 接口 | 用途 |
| --- | --- |
| `GET /v1/jobs/{job_id}` | 最近一次已接纳的运行，含 `run_id`、计算及清理状态 |
| `GET /v1/jobs/{job_id}/attempts/{run_id}` | 精确读取某次历史运行。未知运行返回 `404 JOB_NOT_FOUND` |
| `POST /v1/jobs/{job_id}/attempts/{run_id}/cancel` | 请求取消这一次运行；返回当前数据库记录。重复请求可查询同一终态 |
| `GET /v1/quarantine` | 当前部署待复查的清理失败记录，最多 100 条，按创建时间排序 |

在另一个终端查看正在执行的作业。从响应中取 `run_id` 后可以提交取消。`cancel_requested=true` 表示请求已落盘。检查 `state=CANCELLED` 和 `cleanup_status=CLEAN` 可确认取消和回收都已完成。

```sh
sock=./var/replay/compute/executor.sock
job=example-1
run=$(curl --fail --silent --unix-socket "$sock" "http://localhost/v1/jobs/$job" | python3 -c 'import json,sys; print(json.load(sys.stdin)["run_id"])')
curl --fail-with-body --unix-socket "$sock" -X POST "http://localhost/v1/jobs/$job/attempts/$run/cancel"
curl --fail-with-body --unix-socket "$sock" "http://localhost/v1/jobs/$job/attempts/$run"
```

**计算状态**从 `QUEUED`、`PREPARING`、`RUNNING` 进入 `SUCCEEDED`、`FAILED`、`TIMED_OUT` 或 `CANCELLED`。客户端断开正在提交的同步请求也会取消计算。取消与结算竞争时，以先提交的数据库更新为准。上一次运行的取消地址不能影响后来使用同一 JobID 的作业。

**清理状态**为 `PENDING`、`CLEAN` 或 `QUARANTINED`。执行器使用独立的有限期 context 终止仍运行的容器，等待退出，按已核实的容器 ID 删除，并再次检查资源是否存在。确认容器不存在后删除该运行的已知输入文件和空目录。`kill_sent`、`exit_observed`、`container_absent` 反映实际观察；在创建容器之前结束的任务可直接确认无容器。只有 `SUCCEEDED` 且 `CLEAN` 才可读出指标。清理失败保留 `cleanup_attempts`、`cleanup_failures` 和 `last_cleanup_error`，成功复查后仍可追溯上次失败。

执行器启动时先扫描归属本部署的 Docker 标签、独占输入目录和未完成记录。中断的计算保存 `FAILED / JOB_EXECUTOR_INTERRUPTED`，已接受的取消保存 `CANCELLED`。后台每 3 秒复查遗留资源。未确认的挂载和额外目录项会保留，期间新计算返回 `JOB_RECOVERY_PENDING`。排查时读取 `/v1/quarantine` 的原因，恢复 Docker 的可达性或确认额外文件归属后，再观察 `cleanup_status`。执行器停机期间，镜像内的 30 秒受信任时限仍可终止程序。启动后按原 DatasetID 回读，丢失快照返回 `SNAPSHOT_MISSING`。

从 T02 升级时应先结束旧执行器的作业。旧探针和旧执行器没有此版本的部署及运行标签，自动回收器只处理能核实归属的资源。

## 读取资源记录

| 回执字段 | 含义 |
| --- | --- |
| `created_at`、`preparing_at`、`started_at`、`finished_at`、`cleanup_at` | 对应入队、取得名额开始准备、容器启动、计算结算、清理检查。相邻时间可计算排队、准备、运行和回收用时。 |
| `dataset_id`、`input_sha256`、`input_rows`、`input_bytes` | 原始归档身份，以及执行器写成的独占 Parquet 的 SHA-256、行数和实际字节数。 |
| `stdout_bytes`、`stderr_bytes`、`output_limit_stream` | 执行器实际从两条流读取的有效载荷字节。越过限额的帧在读取其载荷前被拒绝，回执指出哪条流先超限。 |
| `exit_code`、`oom_killed` | Docker 实际等待到的退出码及其报告的 OOM 状态。`JOB_MEMORY_LIMIT` 需要 Docker 确认 OOM。普通程序主动返回 137 会得到 `JOB_PROCESS_FAILED`。因输出超限而被回收的容器保留原输出错误。 |
| `memory_peak_bytes`、`memory_sample_max_bytes` | 前者是 Docker 报告的内核内存高水位，后者是执行器定期采样的最大观测值。未上报高水位时仍可显示采样值，短作业可能在取得第一份样本前已退出。 |
| `cleanup_status`、`cleanup_failures`、`container_absent` | 检查进度、累计失败次数，以及是否已确认容器消失。 |

未观测的字段在数据库为 NULL，状态 JSON 省略该字段。读取完成且没有输出的流会返回 0。迁移保留旧回执的结果和错误，新增字段从实际观测开始填写。

`make test-sandbox` 在准备好的机器上使用临时 PostgreSQL、真实 Docker 和专用固定测试镜像，运行 A16–A21。运行机器需能实际实施 CPU、内存、swap 和 PID 配额。仍可通过 `make test-job-contract` 或 `make test-job-lifecycle` 分项复验。[M3 验收索引](verification/M3.md)
