# 回放研究的只读 MCP 工具

一次研究使用一份由服务端读取的绑定文件。文件指定研究编号、标的、UTC 毫秒截止时间、可见工具、行情窗口、已录制的新闻查询，以及账户和报价的精确观察时间。账户身份和 venue 取自部署配置。一个 MCP 服务实例只服务这一次研究，进程运行期间使用启动时读取的绑定。[示例绑定](../deploy/research-replay.json) · [计划书第六节](project-plan.md#61-固定工具集合)

## 运行示例

按 README 启动本机回放 PostgreSQL，设置 `FIN_DATABASE_URL`，然后在仓库根目录执行以下命令。示例使用首次导入的 `paper-demo` 账户。已有数据库可以用 `bin/fin-agent account` 查询实际账户周期和观察时间，在自己的绑定文件中填写对应值。[回放数据库](../README.md) · [计算执行器](compute-jobs.md)

```sh
make prepare build
bin/fin-agent -config deploy/replay.json migrate
bin/fin-agent -config deploy/replay.json import-fixture evals/fixtures/replay-v1.json
bin/compute-executor -config deploy/replay.json -runtime-dir ./var/replay/compute
```

在第二个终端启动 MCP。给本机服务和调用方设置同一枚专用令牌 `FIN_MCP_TOKEN`，长度至少 32 字节。示例配置监听 `127.0.0.1:8080`。要与操作台并行运行，可以复制 `deploy/replay.json`，把副本的 `listen` 改为另一个回环端口，并把该副本传给 MCP 进程。研究服务只通过私有 Unix socket 使用固定计算执行器。

```sh
bin/fin-agent -config deploy/replay.json serve-research-mcp \
  deploy/research-replay.json "$PWD/var/replay/compute/executor.sock"
```

MCP 客户端使用 `http://127.0.0.1:8080/mcp` 和 Bearer 认证。下面的请求可在第三个终端直接读取夹具的报价，其预期买价为 `59999`，卖价为 `60001`，接收时间为 `1795168800950`。服务支持官方 Go SDK 的 Streamable HTTP，项目内也可通过 `tools.NewServer` 和 `mcp.NewInMemoryTransports` 调用相同的注册表。

```sh
curl --silent --show-error --fail-with-body http://127.0.0.1:8080/mcp \
  -H "Authorization: Bearer $FIN_MCP_TOKEN" \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2025-11-25' \
  --json '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"market.get_quote","arguments":{"symbol":"BTCUSDT"}}}'
```

## 工具和结果

| 工具 | 模型可传的参数 | 返回或失败条件 |
| --- | --- | --- |
| `market.get_closed_bars` | `symbol`、`timeframe`、`limit` | 支持 BTCUSDT、ETHUSDT 的 1h 窗口，研究只允许其绑定标的。`limit` 为 1–10000 的整数，必须命中已录制窗口的行数。结果含 DatasetID、行数、首开与末收时间、质量和最多 3 根末尾预览。 |
| `market.get_quote` | `symbol` | 读取绑定标的和 `quote_received_at` 对应的记录，验证来源时间、接收时间、数量和 5 秒新鲜度。 |
| `news.search` | `query`、`time_range`、`max_results` | 查询为 1–256 字节，`day`、`week`、`month` 对应向前 24 小时、7 天、30 天。逐字匹配已录制的查询与窗口，最多返回 `max_results` 项，取值为 1–5。返回快照 ID、来源类别、内容版本 ID、正文哈希、公开链接、摘录、时点、日期可信度、证据等级及调用回执。 |
| `account.get_snapshot` | 空对象 | 精确读取部署账户在绑定 epoch 和观察时刻的记录，返回该行的组合版本、余额、受管持仓及估值、开放订单和采集时间。通过业务哈希和存档净值核对后才返回。 |
| `analysis.compute_indicators` | `dataset_id`、`tool_id`，可选 `parameters` | 只接受当前研究绑定的 DatasetID 和 `fixed-indicators/v1`。允许省略参数或重述固定参数。经 M3 私有执行器验证本次运行的指标、实际输入哈希和清理回执，返回 `job_id`、`run_id` 及指标。预热不足保留空值与对应的 warnings。 |

`tools/list` 只列出绑定文件明确授权的工具。成功结果的 `_meta` 带有服务端研究编号和截止时间。文本与结构化表示都来自同一个经过 Schema 验证的值。工具调用中的额外字段会失败，客户端提供的消息元数据不能修改服务端绑定。固定计算只产生本地计算作业及回执。[M3 计算契约](compute-jobs.md)

同一资料可以有多份历史记录。服务按绑定的归档 ID、账户周期和观察时刻读取，缺失会返回 `SNAPSHOT_MISSING`。报价或账户在截止时刻已超过新鲜度时返回 `STALE_DATA`。K 线校验来源、行数、闭合和连续性，截止后生成的归档不能用于较早的研究。指标调用先做相同检查，再提交作业。[M1 数据契约](data-contracts.md)

默认回放和严格时点研究要求原始观察早于或等于截止时刻。历史研究可绑定独立的早期档案依据，事后材料仅可按显式工程用途查看。服务同时检查首次观察时间、提供方的发布时间和更新时间。可解析的发布时间标记 `PROVIDER_REPORTED`，仅有日期时按 UTC 整日与研究窗口求交。无法判断发布日期的版本若已在窗口内观察到，可以返回并标记 `UNKNOWN`。已有录制且符合条件的文章为零时返回空数组。未录制的查询返回 `SNAPSHOT_MISSING`。原文链接和摘录只作为数据返回。[证据等级、研究用途与引用核验](research-evidence.md)

## 请求、资源与错误

| 范围 | 已实施的限制 |
| --- | --- |
| HTTP | 仅回环地址，Bearer 认证和跨源检查。HTTP 请求体最多 16 KiB，同一实例最多 8 个在处理的 HTTP 请求。 |
| 单次工具 | 参数最多 4 KiB。同一研究服务实例最多 2 个并发调用。读操作限时 5 秒，计算调用限时 70 秒，执行器另有 30 秒排队和 30 秒运行时限。 |
| 输出 | 每次成功工具结果最多 32 KiB，计入结构化值、文本、转义、结果类型与 SDK 协议元数据。超限返回 `TOOL_RESULT_TOO_LARGE`。 |
| 绑定文件 | 最多 32 KiB，可各绑定 32 个行情窗口及新闻查询。同一行数、同一查询与时间窗只对应一个归档。 |

格式或参数范围错误返回 MCP `isError=true` 和 `INVALID_TOOL_ARGUMENTS`。业务范围错误返回 `SCOPE_MISMATCH`。超大参数、名额用尽、超时和取消分别返回 `TOOL_INPUT_TOO_LARGE`、`TOOL_BUSY`、`TOOL_TIMED_OUT`、`TOOL_CANCELLED`。固定计算的识别错误码保留到 MCP，例如 `JOB_ISOLATION_UNAVAILABLE`。执行器已接纳的失败作业会在 `_meta` 中返回 `compute_job_id` 和 `compute_run_id`，可据此查询原始回执。未知或未授权的工具使用 MCP 协议的工具不存在错误。HTTP 入口的未认证、跨源及超大请求分别返回 401、403、413。

`make test-research-tools` 使用临时 PostgreSQL、正式 MCP HTTP 服务、官方客户端和独立计算进程验证上述边界。固定指标的数值成功及回收需要 Docker 能实施资源配额。[本阶段的实际结果](verification/M4-T01.md)
