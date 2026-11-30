# 离线固定指标作业

本机执行器在已有回放数据库上接收 `POST /v1/jobs`。它读取归档数据集，在一次性容器内计算 M3-T01 的三个指标。前端和研究进程只需要访问执行器的 Unix socket。[固定指标与预热规则](fixed-indicators.md) · [M1 归档格式](data-contracts.md)

## 启动与提交

使用 README 的回放数据库、`FIN_DATABASE_URL` 和样本导入步骤。`make prepare` 准备固定依赖和镜像，`make build` 生成执行器。运行目录归当前用户所有，权限为 `0700`，生成的 `executor.sock` 为 `0600`。以下命令在仓库根目录、同一用户下运行。[数据库及样本导入](../README.md)

```sh
bin/compute-executor -config deploy/replay.json -runtime-dir ./var/replay/compute
```

另开终端提交已导入的 24 根 BTCUSDT 小时样本。`deadline` 为本次请求的绝对截止时间。成功响应包含原 `job_id` 和 `indicators`，样本的 RSI 为 100，布林带中轨为 59990.5。

```sh
deadline=$(date -u -d '+55 seconds' '+%Y-%m-%dT%H:%M:%SZ')
curl --unix-socket ./var/replay/compute/executor.sock --fail-with-body \
  --json "{\"job_id\":\"example-1\",\"dataset_id\":\"922d561dc5cdc5389e670e1a64a28e76cde03c8324dfa434eaba8c37bbcded2d\",\"tool_id\":\"fixed-indicators/v1\",\"parameters\":{},\"deadline\":\"$deadline\"}" \
  http://localhost/v1/jobs
```

| 请求字段 | 规则 |
| --- | --- |
| `job_id` | 1–64 位，首字符为 ASCII 字母或数字，后续也可用下划线和连字符。同一执行器中正在排队或运行的 ID 仅占用一次。完成后重复使用 ID 会再次计算。 |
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
| 408 | `JOB_TIMED_OUT` | 绝对截止时间或执行期限已到 |
| 422 | `SNAPSHOT_CORRUPT`、`JOB_PROCESS_FAILED`、`JOB_OUTPUT_LIMIT`、`INVALID_CONTAINER_STREAM`、`INVALID_INDICATOR_RESULT` | 归档、子进程、输出流或数值结果无效，无可用计算结果 |
| 503 | `JOB_ISOLATION_UNAVAILABLE`、`JOB_CLEANUP_FAILED`、`COMPUTE_UNAVAILABLE` | 缺少资源隔离能力、清理未确认或本地服务不可用 |

`make test-job-contract` 使用临时 PostgreSQL、固定生产镜像和两个独立测试镜像。测试镜像仅由验收代码选择。作业持久状态、取消、崩溃后的回收与资源故障验收由 M3-T03、T04 接续。[M3 验收索引](verification/M3.md)
