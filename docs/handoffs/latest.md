# M2-T05c 回放订单流交接

`make probe-stream` 可复现断线、漏发、回连、重复通知、旧周期回调和强制终止。已有活动回放账户可运行 `bin/fin-agent reconcile-replay SOCKET RUNTIME_DIR` 持续核对。用 `bin/fin-agent reconciliation` 或鉴权的 `GET /api/reconciliation` 查看最近一次连接、已提交游标和独立账户核对结果。[运行说明](../replay-stream.md)

断线时漏发的 0.2 BTC 成交及其 0.0002 BTC 费用被独立 HTTP 账本找回。终态事件已收到但独立账户核对暂不可用时，20.02 USDT 预留持续有效。实际 CLI 被 SIGKILL 后，重启核对最终记入 3 笔成交，净变动 +0.5998 BTC、−59.4398 USDT，预留归零，恢复期间新增提交 0 笔。[验收证据](../verification/M2-T05c.md)

M2 已验收十个离线工作包，本次完成 A12 及 T05。M0、M1 的完整 Gate 仍等待外部条件，M2–M7 的完整 Gate 尚未运行。真实模型、新闻录制及 Testnet 联调继续保留。[里程碑](../milestones.md)

下一项为 M2-T06a 的 A25。用隔离入口在导入旧应用备份前设置数据库之外的 `RECOVERY_REQUIRED`，保留独立交易所账本。夹具应在备份时保留 READY，备份后真实受理并成交。恢复后检查旧 READY 无法发送、旧审批失效、账户和成交缺口可核对，并记录新增提交和外部订单数。其后处理 A14 周期重置、显式风控恢复及带身份校验和 CSRF 保护的最小操作页面。[计划书 §14.5](../project-plan.md#145-m2-确定性交易链)
