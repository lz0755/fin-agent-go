# M5 研究工作台交接

本次交付 M5-T03。执行 `make prepare` 后运行 `make demo-research-console`，按终端指引登录并打开「研究工作台」。当前周期的运行列表、双分支的状态、指标和证据可以直接查看。`console-disagreement` 用于核对分歧及来源。`console-approval` 可在固定计算证据有效时进入已有业务预检和确认卡。[使用说明](../research-console.md) · [逐项验收](../verification/M5-T03.md)

研究运行中的刷新按研究编号重新加载报告，SSE 断线通过原生 `Last-Event-ID` 续传。人工确认的业务回执可使用原键查询。研究挂起时的版本、人工实际批准的版本及订单意图状态分别展示，交易所已受理但提交回包丢失时会显示 `SUBMISSION_UNKNOWN`。可通过 `make test-research-console` 复现浏览器、数据库与交易所的计数。[审批接口](../research-approvals.md) · [业务验收记录](../verification/M5-T02.md)

**下一独立工作包为 M5-T04 的离线演示。** 复用现有研究、确认卡和唯一发送器，串起正常批准、委托受理、撤单与终态核对，另保留一条拒绝路径。记录账户周期、业务哈希、回执、预留释放和独立交易所效果，并核对确认卡的持仓退出说明。连同既有用例复验 A03、A04、A22 至 A24，保留来源诱导进入两路研究时审批与订单权限的业务断言。`integration_testnet` 的对应演示依赖有授权的测试账户及委托范围，按负责人安排保留。完整 M5 仍依赖完整 M2、M4，真实模型及新闻录制的验收状态见里程碑。[计划书 M5](../project-plan.md#148-m5-多-agent-与审批界面) · [阶段状态](../verification/M5.md) · [里程碑](../milestones.md)
