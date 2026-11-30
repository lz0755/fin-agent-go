# 提案载荷与版本契约

`bin/capability preview-proposal evals/fixtures/proposal-v1.json` 在本机读取一份固定人工提案，输出首版及可选的金额修改版。每版输出最终限价、数量、有效期、SHA-256 和以 USDT 表示的限价名义金额。此命令使用夹具时钟，只接受 `replay`，无需数据库、凭证或交易所连接。[输入样例](../evals/fixtures/proposal-v1.json) · [冻结结果](../evals/fixtures/proposal-v1.expected.json)

## 数量与价格

草案指明白名单交易对、BUY 或 SELL、限价，以及基础资产数量或 USDT 名义金额，两种数量输入必须恰选其一。服务端提供提案 ID、归属用户、账本账户与周期、环境、时钟和对应市场的规则。生产集成时由已认证会话、当前账本及受信任的数据适配器提供这些值。样例把它们固定在本地输入文件中。

规范化使用精确十进制。买入限价向下取到 tick，卖出限价向上取到 tick，保证最终限价符合输入指定的买入上限或卖出下限。基础资产数量向下取到整手。输入 USDT 名义金额时，先用金额除以“规范化价格 × 数量步长”取整数商，再乘回步长。金额、价格和数量拒绝指数与浮点 JSON 数字。价格和数量可保留至 18 位小数，乘积保留完整精度。名义金额按限价计算，手续费缓冲及账户预留由风控事务计算。

规则快照的场所和交易对须与服务端绑定相符。市场须开放现货 LIMIT。当前支持 BTCUSDT、ETHUSDT。校验 PRICE_FILTER、LOT_SIZE 以及 MIN_NOTIONAL 或 NOTIONAL 的含端点区间，同时存在两种名义金额规则时取交集。允许 PRICE_FILTER 用显式零关闭价格上下限。本项目只接收正的 tick、step 和可用的名义金额下限。必需规则缺失、重复或自相矛盾时拒绝预览。动态价格范围、账户资金、持仓与委托上限仍需使用最新数据做最终复核。[交易所过滤规则](https://github.com/binance/binance-spot-api-docs/blob/67deb5d7e2621c2b2dbb17b2daa73cf620df165e/filters.md)

## 哈希与引用

规范字节采用紧凑 UTF-8 JSON，十进制输出为去除多余尾零的普通字符串，时间为 UTC Unix 毫秒整数，末尾没有换行。以下是哈希输入的完整字段顺序。业务标识使用最多 64 字符的 ASCII 标识符。首字符为字母或数字，其余允许字母、数字、下划线、短横线。

```text
schema_version, proposal_id, version, owner_id, account_id, account_epoch, environment,
symbol, side, order_type, time_in_force, limit_price, quantity, issued_at, expires_at
```

首个版本号为 1。Schema 标识为 `order-proposal/v1`，订单类型和有效方式固定为 `LIMIT`、`GTC`。哈希覆盖完整规范字节，输出为 64 个小写十六进制字符。研究摘要、证据说明和止损建议属于研究与展示记录。将这些字段放入本样例的可执行草案会触发未知字段错误。

用户选择用 `proposal_id`、`version`、`payload_hash` 唯一指向展示过的条款。复核者必须从服务端读取当前版本并传入当前归属、时钟与规则。复核会重算已存载荷摘要、检查客户端引用，并逐项按最新静态规则校验原值。规则变化让原限价或数量失效时，复核返回错误。提案有效区间为 `[issued_at, issued_at + 120000)`。到期的提案不能继续确认或修改。此期限对既有 GTC 挂单无撤单效力。

金额修改生成后继候选版本，保留标的、方向和原限价，按当前步长重新计算数量，并从本次修改时间重新计时。即使规范化后的经济条款相同，版本号也会进入新哈希。当前版本变为 v2 后，提交 v1 引用会得到 `PROPOSAL_VERSION_MISMATCH`。父任务须在数据库内锁定或条件更新当前 PENDING_APPROVAL，检查有效审批和订单意图，实现修改与确认互斥。审批、意图、预留、outbox 和审计须在同一事务提交。[计划书 §8](project-plan.md#八-提案-审批与订单执行规范)
