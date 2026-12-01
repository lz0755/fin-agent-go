# M2-T01 模拟交易所契约

后续执行器通过 `broker.Orders` 使用由服务端绑定的交易环境、账户和 account_epoch。应用只持有提交、查询、撤单、读取成交及读取事件的接口。当前实现是 A 层测试包 `internal/testutil/fakebroker`，使用私有 Unix socket。现有 `fin-agent` 和 `capability` 两个程序继续提供原有入口。[接口定义](../internal/broker/orders.go)

| 操作 | 输入 | 观察到的效果 |
| --- | --- | --- |
| Submit | 白名单交易对、唯一意图生成的 ClientOrderID、BUY/SELL、LIMIT、GTC、十进制价格和数量 | 受理时产生一笔 NEW 外部订单。明确拒绝返回 BROKER_REJECTED。断连、5xx 或无法识别的成功响应返回 BROKER_OUTCOME_UNKNOWN |
| Lookup | 标的及一个外部订单 ID 或 ClientOrderID | 查询返回当下可见的订单。BROKER_ORDER_NOT_FOUND 记录这一次查询结果。调用方保留未知意图和预留，后续只查询与核对 |
| Cancel | 标的与已知外部订单 ID | 成功时收到 CANCELED。丢失响应时撤单结果未知，需查单和核对成交。已成交部分仍保留 |
| Fills | 标的与已知外部订单 ID | 权威成交列表。每条记录包含来源、账户周期、标的、订单 ID、成交 ID、价格、数量与手续费 |
| Events | 上一条投递的 cursor，以及 1 至 100 的页长 | 游标严格递增。重复投递复用原事件和成交 ID，较旧订单快照可以晚到 |
| Watch | 固定的本机 WebSocket 路径、账户和周期 | READY 报告当前投递位置，EVENTS 和 HEARTBEAT 描述这次会话。断线后从本地已提交的游标读历史页 |
| Inventory | 由服务端绑定的账户和周期 | HTTP 一次性读取独立账本中的余额、开放与终态订单和逐笔成交。无通知的成交也可查回 |

请求和响应中的价格、数量均为十进制字符串。夹具仅接受 BTCUSDT、ETHUSDT 的 GTC 限价单。成交数量不可超过余量，买入成交价不高于限价，卖出成交价不低于限价。早期样例沿用 0 USDT 手续费。成交验收夹具可指定成交时点、费用数额和资产，并按交易对分配成交号。交易所账本按实际费用计算余额。[费用与预留核对](replay-fills.md)

## 外部效果与请求计数

`make test-offline` 在无网络接口的临时 PostgreSQL 容器中分别创建应用数据库 `finagent` 和交易所数据库 `fixture_exchange`。仅后者安装夹具表。每个账户周期拥有独立账本。每次受理、明确拒绝、模拟丢包及查询可见性计数均由数据库行锁串行更新。回包发生在提交之后。不同周期可以出现相同的外部订单号，事件和成交始终带有原始 scope。

`SubmitReceipts` 统计到达对应账户周期提交入口的请求，包含业务拒绝。`ExternalOrders` 统计已受理的外部订单。`Fills` 是实际成交笔数。`Events` 是独立事件数，`Deliveries` 包含重复投递。测试探针另外记录主动 Submit 调用数，便于与服务端接收计数核对。

夹具会拒绝尚未成交完毕的同 ID 订单。既有订单完全成交后再次提交相同 ClientOrderID，可以得到第二个外部订单号。此时按 ClientOrderID 查询返回最近的记录，按外部订单号仍可定位两笔历史订单。生产系统仍须从本地意图保证历史 ClientOrderID 唯一。

## 故障脚本

固定脚本按提交和撤单各自的接收次数消费。可选择 `accept`、`reject` 或 `drop_after_accept`。最后一种先持久化外部效果，再直接关闭连接。一个已受理订单可以配置前几次查单暂不可见。脚本耗尽后继续正常受理合法请求，因此错误重发仍可产生可见的外部效果。[丢包与查询延迟样本](../evals/fixtures/broker-response-loss-v1.json)

测试控制方可配置 `withhold_events`，按交易所原始事件号省略首次投递，后续仍可重投同一事件。WebSocket 中断和独立 HTTP 账本不可用可分别注入，账本仍保存实际成交与费用。[断线样例](../evals/fixtures/replay-stream-loss-v1.json) · [核对协议](replay-stream.md)

测试控制方可向特定订单注入部分或完全成交，也可以重新投递指定事件。客户端协议不提供这些控制操作。重开同一账本会读取已经消费的脚本位置、订单、成交、事件和计数；变更同一账户周期已有脚本会被拒绝。

本夹具验证故障可重现、计数可观察以及账本可恢复。M2-T04a 将同一夹具接入业务发送器，核对了主动提交、独立接收、外部订单、意图和预留。逐笔成交和撤单对账由 M2-T05 接续验证。[发送与故障恢复记录](verification/M2-T04a.md) · [M2 验证索引](verification/M2.md)
