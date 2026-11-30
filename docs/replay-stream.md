# 回放订单流与断线核对

运行 `make probe-stream` 可以复现 WebSocket 断开、独立成交查询暂时失败、漏发与重投、进程终止以及旧周期回调。验收自建两个 PostgreSQL 数据库和本机 Unix socket，使用固定回放订单。所需 Go 模块和 Docker 镜像由 `make prepare` 准备。[验收记录](verification/M2-T05c.md)

## 查看活动回放账户

已有回放交易所、活动账户、数据库配置和专用运行目录时，在一个终端启动核对进程。另一个终端可查看最近记录。用 `SIGTERM` 结束持续核对。

```sh
bin/fin-agent reconcile-replay "$REPLAY_SOCKET" "$REPLAY_RUNTIME_DIR"
```

```sh
bin/fin-agent reconciliation
bin/fin-agent fills
bin/fin-agent orders
```

默认核对进程只读交易所。需要处理已登记的人工撤单请求时，同一核对命令支持 `--process-cancels`。订单提交继续受原审批意图和唯一发送权约束。[撤单命令](replay-cancels.md)

`GET /api/reconciliation` 需要 Bearer 令牌，返回与 CLI 相同的当前周期视图。`last_stream_observation` 首次记录后才出现。

| 字段 | 含义 |
| --- | --- |
| `state`、`reason`、`observed_at` | 最近写入的连接观察及其 Unix 毫秒时间。状态包括 CONNECTED、DISCONNECTED、QUARANTINED 和正常退出时的 STOPPED。SIGKILL 可能留下上次连接记录 |
| `connections`、`failed_sessions_or_dials` | 本周期累计接受的握手次数，以及发生错误的会话或拨号次数，跨进程保存 |
| `retry_after_ms` | 最近一次失败后安排的重连等待毫秒数。成功握手或正常退出后为 0 |
| `last_ready_cursor`、`persisted_delivery_cursor` | 上次握手时交易所报告的投递位置，以及本地最后一个已提交的位置 |
| `distinct_quarantined_messages` | 当前接收周期内按原因和内容指纹去重的可疑消息数，涵盖流消息及已解码的冲突历史页 |
| `startup.result` | 独立账户核对的结果。连接已恢复时仍可能显示 INVENTORY_UNAVAILABLE，此时继续保留待核验的额度 |

## 事件与成交怎样补齐

核对进程通过本机 Unix socket 在固定的 `/order-stream` 上订阅 WebSocket。连接、事件、订单和成交都校验账户、交易环境和周期。服务器先发送带当前投递游标的 READY，随后发送连续的 EVENTS，空闲时每两秒发送心跳。握手后从数据库已提交的游标通过 HTTP 分页补读，与交易所单独保存的全部订单、逐笔成交和余额核对。[Broker 契约](broker-contract.md)

每页最多 100 条。首次接受的原始事件与投递游标同一事务落盘，同时记录首个来源 HTTP 或 WEBSOCKET。迟到的重叠页须与 HTTP 对应位置及已存事件一起校验。冲突回滚整页。隔离表保留接收周期、原因、内容指纹及有界消息；超出 256 KiB 的帧只记原因。旧连接的回调在数据库事务中再次核验当前周期。

断连与成功重连都会触发独立 HTTP 核对。空闲连接约每 30 秒核对一次，断连期间约每 5 秒一次。连续短会话失败后分别等待 1、2、4、8、15 秒，以后每次 15 秒。持续至少 30 秒的会话结束后从 1 秒开始。握手和空闲读分别限时 3 秒和 8 秒。回放客户端读取 `GET /inventory`，遇到旧夹具返回 HTTP 405 时使用旧协议的只读 `POST /inventory`。

即使成交从未出现在投递历史中，独立账本也能补回价格、数量和实际计费资产。入账后，按已有规则等到新鲜、匹配的账户快照才调整预留。同一成交的重复通知只推进投递位置。[成交与预留](replay-fills.md)
