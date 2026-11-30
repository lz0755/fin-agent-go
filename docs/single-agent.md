# 用冻结快照运行单 Agent 研究

在仓库根目录使用 Go 1.27.4。按 README 的“查看第一份回放”启动本机 PostgreSQL 并设置 `FIN_DATABASE_URL`。仓库样例采用初次导入的 `paper-demo` 账户、24 根 BTCUSDT 小时线和一份合成新闻。模型响应由本进程的固定传输提供，Eino 负责生成请求、解析工具调用和接收工具消息。五个工具来自正式 MCP 注册表。`make build` 同时生成主程序和 `fin-research-worker`，使用时将两个可执行文件放在同一目录。研究命令通过该工作进程加载 Eino，并继承命令行进程的 PID 与信号。[数据库启动步骤](../README.md#查看第一份回放) · [研究绑定](../deploy/research-replay.json) · [模型夹具](../evals/fixtures/single-agent-no-action.json)

```sh
make prepare build
bin/fin-agent -config deploy/replay.json migrate
bin/fin-agent -config deploy/replay.json import-fixture evals/fixtures/replay-v1.json
bin/fin-agent -config deploy/replay.json run-research \
  deploy/research-replay.json deploy/research-budget.json \
  evals/fixtures/single-agent-no-action.json "$PWD/var/replay/compute/executor.sock"
bin/fin-agent -config deploy/replay.json research-run research-demo
```

样例只调用报价和新闻。预计输出 `COMPLETED`、`result.action=NO_ACTION`，含一份与当次新闻回执匹配的 `evidence_ids`，两次模型调用、两次工具调用和 506 Token。夹具报告的输入用量为 390，输出用量为 116，按演示价格计算为 738,000 纳美元，即 0.000738 美元。真实模型服务费用为零。

需要计算指标时，在另一个终端启动 `bin/compute-executor -config deploy/replay.json -runtime-dir ./var/replay/compute`，并传入对应的绝对 socket 路径。工具将固定程序的作业编号、运行编号及结果写入研究记录。`make test-single-agent` 会启动一次性禁网 PostgreSQL 和执行器，并验证实际容器计算；宿主 Docker 需要能强制执行项目声明的资源限制。[计算执行器](compute-jobs.md) · [MCP 参数](research-tools.md)

## 预算和费用

| 范围 | 默认值与核算方式 |
| --- | --- |
| 并发与期限 | 同时 2 个研究任务，每次研究总期限 120 秒。研究任务独立占用 PostgreSQL 会话锁。模型和 MCP 共用完成期限。 |
| 调用次数 | 每个 Agent 最多 3 次模型调用、4 次工具调用。一次研究最多 8 次模型调用、12 次工具调用。一次格式修复也占用模型调用和 Token。 |
| Token | 总量 30,000。每次先按完整消息历史和工具定义的 UTF-8 编码字节数除以 4 向上取整，再加本次最大输出量。样例最大输出量为 1,024。 |
| 日、月预算 | 两个研究任务及其分支共同使用部署的 UTC 自然日、自然月账本，归属日取自调用预留时刻。离线配置的演示上限为每日 1 美元、每月 10 美元。 |
| 演示单价 | 输入 1,000 纳美元/Token，输出 3,000 纳美元/Token，本地归档工具每次 0 纳美元。价格版本、日期、合成标记与运行输入一起冻结。 |

每次运行保存适配器名称、模型 ID、响应格式、系统提示词版本与 SHA-256、绑定及价格表。调用记录先保存估算和最大输出。收到有效用量后，`actual_input_tokens`、`actual_output_tokens`、`usage_basis=PROVIDER` 给出夹具模拟的服务端回执；即使请求失败或实际用量越过限额，也保存这笔用量。缺失或无效回执按原预留保守核算，`usage_basis=ESTIMATED`，实际 Token 字段为空。`totals.model_calls_without_usage` 指出仍按预留量核算的模型调用数。超限时可读取此前取得的观察和费用。[预算配置](../deploy/research-budget.json) · [离线价格表](../internal/research/fixture-prices-v1.json)

## 结果、取消与重启

`result` 是研究结论。`COMPLETE` 可给出 `NO_ACTION`。要保留 `BUY` 或 `SELL` 的研究方向，进程必须见到本次有效 K 线、同一 DatasetID 的有效固定指标和绑定账户的快照。新闻引用从已成功返回的新闻回执验证。可选新闻缺失或固定指标预热不足时，返回 `INSUFFICIENT_EVIDENCE`、`NO_ACTION` 和缺失原因。过期行情、越权工具或无效引用会使运行失败。研究命令对业务提案、审批和订单意图的写入数均为零。

在第二个终端运行 `bin/fin-agent -config deploy/replay.json cancel-research RUN_ID` 可对活动任务请求取消，再用 `research-run RUN_ID` 查终态。主动取消记为 `CANCELLED`，到期记为 `TIMED_OUT`，额度耗尽记为 `BUDGET_EXHAUSTED`。这些状态以及 `FAILED` 和 `INTERRUPTED` 均保留此前记录的调用，`result` 为空；`run-research` 输出 JSON 后以非零状态退出。

工作进程的数据库专用会话中断时，进程会终止研究并保留已经产生的费用。进程被强制终止后，`research-run` 可以依据 PostgreSQL 已释放的工作会话锁识别中断，将未结算调用标为 `UNKNOWN` 并保留原预留。同一 `run_id` 和同一组冻结输入重新运行时返回原回执。更换了预算、研究绑定或模型夹具文件内容后，须为这次新研究指定新的 `run_id`。用量和工具结果保存在 `research_calls`，研究状态和输入绑定保存在 `research_runs`。[迁移 022](../migrations/022_single_agent_runs.sql)
