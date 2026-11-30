# 回放账户的日内亏损熔断

`make probe-drawdown` 运行离线 PostgreSQL 验收。系统记录每份有效账户快照，无需等到有用户审批时才判断亏损。熔断作用于同一回放账户周期内的全部交易对。[冻结价格序列](../evals/fixtures/replay-drawdown-v1.json)

## 触发和持久化

使用账户周期和 UTC 日期定位日初基线。受管净值包含 USDT、BTC、ETH 的可用及冻结资产，挂单和预留不额外计入净值。基线大于零且当前净值乘以 100 小于或等于基线乘以 95 时触发。使用 PostgreSQL 精确 numeric 运算，当前回放没有外部资金划转输入。归属、时效、重复观察冲突和估值检查沿用账户采集契约。[账户契约](data-contracts.md)

触发观察、熔断记录、组合版本变化、确定未发送买单的终止和预留释放在同一事务内完成。仅价格改变也能触发熔断。一个观察同时改变余额和熔断状态时，组合版本推进一次。行情反弹、重复采集、进程重启和建立下一 UTC 日基线会保留首次触发的证据。迁移 008 扫描旧回放历史，从有效日初基线之后的观察中找出每个周期的首次触发记录，并保留原历史快照版本。

`bin/fin-agent account` 和 `GET /api/account` 返回回放字段 `drawdown`。已建立的当日基线写入 `baseline_at` 和 `baseline_nav_usdt`。触发时另有 `halt_at`、`halt_baseline_at`、`halt_baseline_nav_usdt` 和 `halt_nav_usdt`，跨日仍指向原触发日。金额单位为 USDT，时间单位为 UTC Unix 毫秒。

## 审批和预留

| 账本状态 | 回放行为 |
| --- | --- |
| 已熔断，申请新增买入 | 记录 DAILY_DRAWDOWN_HALT 和首次触发证据，等待中的提案保留，可重读已有审批的最终状态 |
| 同一账户内可证明未发送的 READY 买单 | 按状态条件更新为 ABORTED，释放 USDT 本金和费用预留，保存释放明细。审批、意图和 outbox 保留原标识 |
| DISPATCHING、SUBMISSION_UNKNOWN | 保留预留。查回原订单并建立有效映射后，仍开放的增仓买单进入撤单流程 |
| 有有效映射的增仓挂单 | 自动排入撤单队列，已成交部分保留，剩余预留等待终态与账户核对 |
| 人工卖出 | 复核当前可卖数量、未反映卖出预留、报价及其他静态规则。卖出金额可超过净值的 10% |
| 日期切换 | 当日尚无有效账户观察时暂停审批。已有当日有效观察但缺少盈亏基线时，新增买入继续暂停，人工卖出须用已核实的可用持仓。建立基线沿用账户采集的核对流程 |

首次审批的最后一次时钟读取也检查 UTC 日期。日内熔断自 `replay-spot-capacity/v2` 起生效，v3 增加启动账户核对，v4 增加成交结算后的快照时点校验。准入或业务拒绝把对应观察、组合版本、金额与熔断依据保存在 `risk_decisions`。已有提交可能的意图继续承担未决影响。v5 已接入已知增仓挂单撤单和终态释放。同一周期的风险恢复使用下述独立复核记录。[回放撤单](replay-cancels.md) [额度政策](replay-capacity.md)

## 同一周期内恢复增仓资格

在服务配置中设置 `owner_id`，使用发送器的固定运行目录和独立回放交易所的 Unix socket。运行 `make probe-resume` 可在临时数据库复现实例。操作员可以在发送器运行时发起核对。

1. 通过 `account`、`orders`、`fills` 和 `reconciliation` 查看当前账户及未决项。报价或账户观察超过 5 秒时，按回放采集流程刷新报价和 `observe-replay`。逐笔成交、终态或预留需要补账时先运行原有对账流程。[回放采集](replay-epochs.md) · [成交核对](replay-fills.md)
2. 运行 `review-risk-resume`。核对返回的周期、操作者、触发净值、当日基线、当前净值、组合版本，以及开放卖单、待发卖单和已记成交数。服务端分别读取本地快照与交易所账本，比较余额、订单、成交、手续费和剩余预留。
3. 确认依据后，取返回的 `review_hash`，用本次操作专用的 `KEY` 调用 `resume-risk`。确认时重新读取两个账本。如果新观察的报价与经济事实一致，原复核继续有效。价格、持仓、订单、成交、组合版本或熔断发生变化时，需要重新核对。数据库回包丢失后使用同一请求键查询结果或重试。

```sh
bin/fin-agent -config "$CONFIG" review-risk-resume "$SOCKET" "$RUNTIME_DIR"
bin/fin-agent -config "$CONFIG" resume-risk "$SOCKET" "$RUNTIME_DIR" "$KEY" "$REVIEW_HASH"
bin/fin-agent -config "$CONFIG" risk-resume-status "$KEY"
bin/fin-agent -config "$CONFIG" epoch-audit "$EPOCH" halts
```

若原周期仍在熔断、且错过了 UTC 日界的有效快照，先采集新一天的报价与账户观察，再运行 `bin/fin-agent -config "$CONFIG" reconcile-risk-baseline "$SOCKET" "$RUNTIME_DIR"`。账本核对通过后，命令按实际观察时刻和受管净值建立当天的首个基线，输出复核凭据。重复调用可读回同一凭据。原熔断继续生效，接下来仍须运行上面的复核与确认命令。已有日初基线不能被该操作覆盖。

恢复资格要求当前 UTC 日有有效基线，受管净值必须严格高于该基线的 95%。当日基线 1,000 USDT 时，净值 950 会持续阻止恢复。跨日继续保留原触发证据，同时依据新一天已核实的基线评估当前亏损。未知提交、未决撤单、独立账本差异、未入账成交和不匹配的预留都阻止恢复。经核对的减仓卖单可继续挂单，部分成交后保留其剩余数量。

确认成功后，原周期的组合版本加一，回执关联原触发、复核快照和确认快照。已终止的买单保留终态，新的增仓仍须审批。同一周期再次达到阈值时系统记录新一笔熔断并处理当时的买单。`epoch-audit EPOCH halts` 逐次返回触发、恢复时间、操作者、请求键和证据哈希。备份隔离和交易所换期各有独立的恢复流程。[备份隔离](replay-backup.md) · [账户换期](replay-epochs.md)

## 本机操作 API

`serve-operator SOCKET RUNTIME_DIR` 使用配置中的回环地址、账户和操作者。通过运行环境分别注入 `FIN_API_TOKEN` 与 `FIN_OPERATOR_TOKEN`，两者须不同且各至少 32 字节。只读客户端继续使用原令牌。普通 `serve` 仅开放读取路径。浏览器可在本机 `/console/` 登录后进入「风险恢复」。命令行客户端调用下列恢复操作时使用 `Authorization: Bearer <FIN_OPERATOR_TOKEN>`。POST 请求的媒体类型为 `application/json`。请求体中的环境、账号、套接字和目录字段会被拒绝。

| HTTP 请求 | 输入或用途 |
| --- | --- |
| `POST /api/account/resume/review` | 发送空对象 `{}`，返回已核对的事实、时间和哈希 |
| `POST /api/account/resume` | 发送 `{"request_key":"resume-001","review_hash":"<review_hash>"}`，返回已提交的回执。请求键使用 1–64 个 ASCII 字母、数字、下划线或连字符，并以字母或数字开头 |
| `GET /api/account/resume/{key}` | 按操作键读取绑定账户与操作者的历史回执 |

[复现实测结果](verification/M2-T06c.md)
