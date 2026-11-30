# M2-T06a 旧备份隔离恢复交接

`make probe-restore` 使用隔离的 PostgreSQL 和本机回放交易所验证 A25。日常备份由 `backup-replay` 同时保存数据库、快照和内容清单。历史恢复应在原发送器退出后，把备份导入新的空库，沿用原服务目录。用 `recovery-status RUNTIME_DIR` 查看部署标记与数据库隔离状态，用 `review-restored-replay SOCKET RUNTIME_DIR` 核对原交易所。[操作手册](../replay-backup.md)

旧备份中的一笔 READY 买单随后成交 0.6 BTC。恢复后查回原单和 0.0594 USDT 手续费。新鲜账户观察到达前保持 60.06 USDT 预留，其后结清。原发送一次，恢复发送零次，交易所共受理一笔订单。恢复进程被 SIGKILL、查无原单、同一 ClientOrderID 出现两笔订单、行情文件缺失及新闻文件损坏等情况也已复验。[验收记录](../verification/M2-T06a.md)

M0、M1 的独立离线工作包和 M2 的十一个离线工作包已通过。M0、M1 完整 Gate 等待外部条件，M2–M7 完整 Gate 尚未运行。真实模型、外部新闻及 Testnet 验收继续保留。[里程碑](../milestones.md)

下一项为 M2-T06b 的 A14。在独立回放账本中模拟交易所重置，暂停旧周期，保留其未决意图、预留与审计。以操作人员的显式核对进入服务端分配的新周期，验证旧提案、旧回调及相同外部订单号不能影响新账。风险恢复和带身份校验的最小操作页面随后接入。[计划书 §14.5](../project-plan.md#145-m2-确定性交易链)
