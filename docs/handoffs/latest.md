# M4-T02 新闻证据与引用回放交接

`news.search` 现在返回历史可用性等级以及每次成功调用的回执。服务端绑定研究时点和证据用途。`fin-agent verify-news-citations BINDINGS RECEIPTS REFERENCES` 可在独立进程中恢复同一次检索实际返回的内容，并按证据 ID 核验引用。原始采集库与回放库可分开保存，经 `import-news-recording` 验证导入的新闻副本能独立回放。[启动和核验示例](../research-evidence.md)

M4-T02 离线 PASS。使用真实 PostgreSQL、正式 MCP 客户端及合成录制数据验证三种等级、同一网址改稿、较晚日期和新增文章过滤、版本索引冲突、回执越界、快照或档案依据丢失。迁移 021 为既有新闻保留先前的首次观察时间。并发重复发布同一原始响应时会核对文件和全部元数据。[验收记录](../verification/M4-T02.md)

下一离线包为 **M4-T03 单 Agent 循环与共享预算**。研究进程需要保存自身观察到的成功工具回执，模型只提供证据引用。将调用和 Token 的预留及修正、总期限、取消、结构化结果、失败及 NO_ACTION 接入同一研究流程。M4 的完整 Gate 还需后续报告与真实模型基线。M0–M3 原有外部验收继续保留。[阶段索引](../verification/M4.md) · [里程碑](../milestones.md)
