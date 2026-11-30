# 从双 Agent 研究进入人工审批

使用 `make prepare` 准备锁定的 Go 模块与镜像后，运行 `make test-research-approval`。它在临时数据库、独立模拟交易所与真实计算容器上，从一次双 Agent 研究走到人工决定、进程重启和重复唤醒。完整路径使用支持 CPU、内存与 PID 限额的 Docker。[冻结的方向样本](../evals/fixtures/dual-agent-approval-v1.json) · [双 Agent 运行手册](dual-research.md)

## 准备确认卡

在已有回放账户运行 `run-dual-research`。可以使用上述冻结的双 `BUY` 响应与双 Agent 手册中的数据库、绑定和固定执行器。为新的模型文件分配新的研究编号。通过 `research-report RUN_ID` 可以看到 `synthesis.eligible_for_proposal_precheck`。方向分歧或证据不足的研究仍可作为报告阅读。

在持续提供有效报价和账户快照的回放服务上，以下命令请求使用 75 USDT 作为拟议的成交金额。`RUNTIME_DIR` 取该部署的回放发送器或操作台实际使用的绝对路径。历史研究使用冻结行情的时钟，业务预检使用服务端当前时间。[账户运行条件](operator-console.md)

```sh
bin/fin-agent -config deploy/replay.json prepare-research-approval RUN_ID 75 RUNTIME_DIR
bin/fin-agent -config deploy/replay.json research-approval RUN_ID
```

后端重新核验研究证据，再用当前有效账户快照中的卖一价生成买入候选，用买一价生成卖出候选。回放交易规则负责限价与数量的精确取整。新鲜度、日内熔断、交易所过滤规则、现金或可卖余额、待决订单和硬额度均通过预检后，原有业务服务才创建 `PENDING_APPROVAL` 确认卡。此时资金预留为 0。研究报告中的时间统一使用 UTC。最初提案版本、预检、研究报告哈希、Eino 检查点和挂起位置在同一 PostgreSQL 事务中提交。保存检查点期间如果账户快照超时或出现了价格不同的新报价，整笔事务回滚。相同研究和金额可以重试，不同的初始金额会得到冲突。调整金额使用确认卡的修改入口。[提案契约](proposal-contract.md) · [迁移 025](../migrations/025_research_approval.sql)

也可以通过研究工作台输入金额并打开同一份确认卡。卡片显示经原绑定哈希核验的研究时点、当前业务观察时间及对应版本。若绑定损坏，研究时点显示待核验，已提交的业务条款和订单状态仍可单独查回。在「关联审批」可查看恢复进度和订单意图。[在浏览器中审阅](research-console.md)

## 查看与恢复

通过本机操作台打开正常的业务提案。修改金额会产生新版本，并重新核验研究和额度。确认始终使用当前版本与内容哈希。研究归档或计算回执失去验证依据时，确认与修改返回失败，操作员仍可拒绝。拒绝、过期或已有业务审批均可作为工作流的恢复依据。恢复节点在账户锁内读取业务状态。命令中的 `VERSION` 使用当前展示的提案版本。

```sh
bin/fin-agent -config deploy/replay.json resume-research-approval PROPOSAL_ID VERSION RUNTIME_DIR
bin/fin-agent -config deploy/replay.json research-approval RUN_ID
```

| 字段 | 含义 |
| --- | --- |
| `initial_proposal` | 挂起研究时的业务提案 ID、版本与内容哈希。 |
| `current_proposal`、`proposal_state`、`expires_at` | 当前账本中的提案版本、审批状态与到期时间。 |
| `research_state` | `WAITING` 表示研究仍在等待读取决定。`RESUMED` 表示工作流已读取并保存一次决定。人工确认已提交但尚未唤醒研究时，可以同时看到 `WAITING` 和业务 `APPROVED`。 |
| `resolved_proposal`、`resolution`、`resumed_at` | 实际恢复所依据的版本、哈希、结果与恢复时间。到期时 `resolution` 为 `EXPIRED`，业务提案仍可显示原来的待审批状态，再次确认会返回 `PROPOSAL_EXPIRED`。 |
| `intent` | 来自交易账本的订单意图和当前状态。发送回包不确定时显示 `SUBMISSION_UNKNOWN`，发送器继续按现有规则核对。 |
| `research_report_sha256` | 创建提案时核验的研究报告哈希。 |

尚在等待有效人工决定时，唤醒返回 `WAITING`。已替代的版本返回 `PROPOSAL_VERSION_MISMATCH`。多个进程唤醒同一已决定版本时只保存一次恢复时间。后续查询仍能反映订单的新状态。检查点损坏、版本不兼容、原始档案丢失时，可以单独读取提案、审批与订单记录。[恢复实现](../internal/research/approval_workflow.go)

## 本机操作接口

操作监听器使用现有回环地址、登录会话、CSRF 与来源校验。请求体使用 JSON。工作流检查点和挂起位置由服务端从数据库解析。

| 请求 | 业务输入或输出 |
| --- | --- |
| `POST /api/operator/research-runs/{id}/proposal` | `{"quote_amount_usdt":"75"}`。服务端绑定账户、周期、归属、标的、方向和定价。 |
| `GET /api/operator/research-runs/{id}/proposal` | 通过研究编号查询关联提案和恢复进度。 |
| `GET /api/proposals/{id}/research` | 通过业务提案编号查询同一份状态。 |
| `POST /api/proposals/{id}/research-resume` | `{"version":2}`。用页面显示的当前版本读取已提交的决定。 |

审批、拒绝与修改沿用 `/api/proposals/{id}/approve`、`/reject` 和 `/revisions`。如果确认回包丢失，可以用原请求键查业务回执，再以当前版本唤醒。研究恢复返回成功时，外部订单仍按发送器记录的状态展示。[本机操作台](operator-console.md) · [验收记录](verification/M5-T02.md)
