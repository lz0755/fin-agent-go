# M4-T01 只读研究工具交接

本机回放服务现可提供 `market.get_closed_bars`、`market.get_quote`、`news.search`、`account.get_snapshot` 和 `analysis.compute_indicators`。`fin-agent serve-research-mcp` 接受由服务端读取的研究绑定文件和固定执行器的 Unix socket 绝对路径。示例绑定与 M1 的 24 根 BTCUSDT 夹具匹配。服务使用专用 `FIN_MCP_TOKEN`。[启动与调用示例](../research-tools.md) · [示例绑定](../../deploy/research-replay.json)

M4-T01 离线 PASS。A15 覆盖带正确文件哈希的未收盘 K 线。A22 已验证新闻文本和调用参数无法增加工具权限。正常、预热不足、计算失败的回执均经过正式 MCP 和 M3 执行器验证。服务在真实 PostgreSQL 锁竞争下执行并发上限和超时，释放名额后可继续读取。本机 Docker 缺少 cgroup 委派，数值成功路径取自实施配额的 CI。[测试证据](../verification/M4-T01.md)

下一离线包是 **M4-T02 证据归一化与快照回放**。沿用现有 `evidence_id`、归档哈希、抓取与首次观察时刻，实现可核对的引用与历史可用性等级，覆盖缺失或内容不匹配的引用。完整 M0–M3 仍有预留的外部验收和前置依赖，完整 M4–M7 为 NOT_RUN。[阶段索引](../verification/M4.md) · [里程碑](../milestones.md)
