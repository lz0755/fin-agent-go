# 单 Agent 与双 Agent 的离线对照

`make test-agent-comparison` 对同一个 BTCUSDT 或 ETHUSDT 快照先后执行 `run-research` 和 `run-dual-research`，再通过 `research-report` 核验两份报告。24 份快照分别运行两种读取方案，共 48 对、96 次研究。开发集有 6 个事件、9 份快照，冻结集有另外 12 个事件、15 份快照。两组单独汇总，调优只使用开发事件。[事件分组](research-corpus.md) · [冻结协议和预设结果](../evals/fixtures/agent-comparison-v1.json)

## 复现

```sh
make prepare
make test-agent-comparison
```

使用 Go 1.27.4、PostgreSQL 17.6 和能执行项目资源限制的 Docker。每个快照运行在独立数据库内，两侧读取同一账户、同一 epoch、同一归档目录和同一固定计算执行器。每次指标请求都取得独立的容器作业与可核验回执。每对运行交替安排先后顺序，计时受本机负载与容器启动影响。[计算环境](compute-jobs.md) · [配对测试](../integration/comparison_run_test.go)

终端的 `comparison_results=` 指向当次结果目录。`go-test.jsonl` 保存原始事件，`agent-comparison.json` 保留逐例输入与响应哈希、费用、节点、断言、耗时和对应日志行，`agent-comparison.md` 汇总各组分母与结果。支持用同一程序读取完整集成测试的原始事件。[报告生成器](../scripts/agent-comparison.py)

```sh
python3 -I -B scripts/agent-comparison.py "$run_dir/go-test.jsonl" --output "$run_dir"
unzip -p evals/fixtures/agent-comparison-scripts-v1.zip rs-05/news/single.json | python3 -m json.tool
```

`run_dir` 取终端输出的目录。ZIP 内 96 个原生文件保存模型响应、工具请求、返回用量和下一轮所需的工具回执。上层清单锁定 ZIP、预算、价格表、语料和提示词摘要。两种工作流读取相同的 `fixture-model-v1`、`json_object` 和 `record.Decision` 契约。接口各自保留原有的报告版本，双 Agent 报告额外保存角色分歧与汇总。[冻结响应](../evals/fixtures/agent-comparison-scripts-v1.zip) · [正式输出校验](../internal/research/single_agent.go)

## 同输入和实际读取

两侧均绑定原生快照的五个工具、全部数据集和新闻查询。研究编号分别生成。核对时将编号还原为样本 ID，再比较 scope、报价、已收盘 K 线、账户、固定指标及实际新闻版本。指标尝试编号独立，按同一输入窗口和各个测量值核对。每次研究结束还检查研究账户中的提案、审批和订单意图均为零。

| 读取方案 | 单 Agent | 双 Agent | 适用观察 |
| --- | --- | --- | --- |
| `market` | 在节点的四次工具额度内读取 K 线、指标、账户和报价 | 一个共享步骤读取同四项证据，两路分别形成观点 | 同来源、同数值的市场证据对照 |
| `news` | 读取 K 线、指标、账户和新闻 | 共享四项市场证据，情报与反方各读取同一条归档查询 | 对照引用和观点分歧，同时披露双 Agent 多读的报价和第二次新闻工具调用 |

过期账户会提前终止单 Agent。双 Agent 会保留共享阶段的错误，并允许分支交回带缺口的观点。逐例报告保留实际成功读取的来源、终态和消耗。固定情景含同向、分歧、短历史、过期、格式修复、上游失败，以及结构合格但单位错误的数值声明。返错及修复脚本在两个读取方案中使用相同的样本标签。[节点与指标口径](../integration/comparison_metrics_test.go)

## 预算与质量

每个节点最多 3 次模型、4 次工具调用，整次研究最多 8 次模型、12 次工具、30,000 个 Token，每次输出上限 1,024。因节点数不同，单 Agent 最多使用 3 次模型回合，双 Agent 的两路合计最多 6 次模型回合。共享工具计入整次研究，格式修复全程最多一次。固定价格表按输入每 Token 1,000 纳美元、输出每 Token 3,000 纳美元、单次本机工具 0 纳美元逐笔核对。报告分别给出授权上限、实测调用、输入及输出 Token、模拟费用和实付费用。[正式预算](../deploy/research-budget.json) · [固定价格](../internal/research/fixture-prices-v1.json)

- 首次结构合格率按单 Agent、情报、反方分别统计。每个应生成决策的节点占一个分母。实际工具回合从首次生成计数中剔除，未返回有效结构记失败。修复后通过另列。确定性汇总器没有模型调用。
- 数值支持率以实际发出的合法结构为输入，逐条核对工具编号、字段、十进制值、单位、标的及观察时间。单位错误且被业务报告撤回的声明仍计入分母。新闻引用与该角色实际收到的已校验新闻回执核对。
- 研究时延从受理至持久化终态。另计启动研究 CLI 至正式报告回读结束的端到端时间。按完成、降级、失败分别列样本数及最近秩 P50/P90，保留空组。
- 另在快照采集时点，以相同的原始账户状态和现货规则，通过人工提案最终确认入口分别验证小额足额卖出、卖出超出持仓、限价偏离中价三种条件。每笔控制使用隔离账户，核对数据库中实际风控理由及意图绑定。合法控制的误拒与违规控制的拦截各有分母。这些控制与两种研究流程独立计数。[风控控制组](../integration/comparison_protocol_test.go)

本包的 A 层观测来自固定响应和 `RECONSTRUCTED` 新闻。研究观点为预先编写的测试输入。真实模型调用、真实质量对照、人工研究结论、预测收益及 Testnet 均保留各自的验证条件。[阶段状态](verification/M6.md)
