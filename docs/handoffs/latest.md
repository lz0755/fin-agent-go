# M5 研究审批交接

本次交付 M5-T02。由操作员输入 USDT 金额，后台从同一账户的当前行情取价。两份研究意见和证据通过核验、业务预检通过后，`prepare-research-approval` 同时保存待审批提案与研究检查点。使用 `research-approval RUN_ID` 可查看最初版本、当前版本、实际人工决定及订单意图。进程重启后使用 `resume-research-approval PROPOSAL_ID VERSION RUNTIME_DIR` 读取已有决定。[运行手册](../research-approvals.md) · [逐项验收](../verification/M5-T02.md)

同一份研究可以在 v1 挂起、在 v2 批准。交易所已受理而回包丢失时，业务意图保留 `SUBMISSION_UNKNOWN`。页面应同时展示研究是否已读取决定、业务审批结果及意图状态。按研究或提案编号查询都使用已登录会话，服务端保存的检查点编号和挂起位置不会出现在公开响应中。[HTTP 契约](../research-approvals.md#本机操作接口) · [数据库迁移](../../migrations/025_research_approval.sql)

**下一独立离线工作包为 M5-T03。** 把情报与反方的进度、分歧、证据与指标接到现有单页操作台和 SSE。复用本包的提案查询及唤醒接口和 M2 的确认卡，用实际刷新与断线重连验证 A03、A04、A24，同时核对研究调用、唯一审批、意图、预留及模拟交易所收到的提交次数。M5-T04 的离线演示随后进行，真实模型、新闻录制与 Testnet 验收按负责人安排保留。完整 M5 还依赖完整 M2、M4。[M5 验收表](../verification/M5.md) · [里程碑](../milestones.md)
