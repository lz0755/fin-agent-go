# 回放账户备份与隔离恢复

当备份里的买单仍是 READY，交易所可能早已受理并成交。恢复时必须同时保留交易所的独立历史和应用的原预留。运行 `make probe-restore` 可在临时 PostgreSQL 环境中复现这个场景，包括在数据库刚导入时强制终止恢复进程。[A25 验收](verification/M2-T06a.md)

## 制作备份

适用于本机 replay 部署的单账户专用应用数据库，业务对象位于 `public`。源库至少已经运行迁移 013。主机上的 `pg_dump`、`pg_restore` 使用与服务器匹配的 PostgreSQL 17 客户端。离线探针使用固定 PostgreSQL 容器附带的两个程序。

下面的 `SOURCE_DSN` 和 `TARGET_DSN` 分别指向原数据库和新建的空恢复数据库。`SOURCE_CONFIG` 和 `TARGET_CONFIG` 使用相同的 replay 账户配置，目标配置的 `snapshot_dir` 指向单独的恢复目录。`RUNTIME_DIR` 是原发送器一直使用的绝对路径。`BUNDLE` 是尚未存在的备份目录，父目录应已存在。

```sh
FIN_DATABASE_URL="$SOURCE_DSN" bin/fin-agent -config "$SOURCE_CONFIG" backup-replay "$BUNDLE"
```

备份命令导出一个 PostgreSQL 一致性快照，从同一时点读取数据库和全部已登记的行情、新闻文件清单。输出包含 `database.dump`、`snapshots/<SHA256>.json` 和最后发布的 `manifest.json`。清单记录账户、周期、备份时间、数据库转储的 SHA-256 以及每个文件的类别和内容 ID。把整个目录作为一份备份保存。恢复入口用于运维方管理的本项目备份，SHA-256 用于校验完整性。

## 恢复到空数据库

1. 停止原发送器或 `reconcile-replay` 进程并等待退出，可在运行终端按 Ctrl+C。保留同一服务目录。模拟交易所继续使用自己的原账本。
2. 在同一个受管本机 PostgreSQL 服务上准备一个空的应用数据库和独立的快照目录。使用已配置本机 `PGHOST`、`PGPORT`、`PGUSER` 的维护账户时，可用 `createdb finagent_recovered` 创建新库。将 `TARGET_DSN` 指向该新库。
3. 使用下列命令导入。恢复会临时占用约一份数据库转储大小的磁盘空间，用于把已核验的字节交给 `pg_restore`。

```sh
FIN_DATABASE_URL="$TARGET_DSN" bin/fin-agent -config "$TARGET_CONFIG" restore-replay "$BUNDLE" "$RUNTIME_DIR"
FIN_DATABASE_URL="$TARGET_DSN" bin/fin-agent -config "$TARGET_CONFIG" recovery-status "$RUNTIME_DIR"
```

恢复程序先取得服务目录独占锁与目标数据库的发送器锁。原进程仍在时返回 SENDER_ALREADY_ACTIVE。完成校验后，它将清单指纹持久写入服务目录的 `RECOVERY_REQUIRED`，建立目标数据库隔离记录，然后用一个 PostgreSQL 事务导入。源库和已有业务对象的数据库会被拒绝。重复执行相同的恢复命令可以继续先前中断的导入。

| `phase` | 操作含义 |
| --- | --- |
| NORMAL | 此数据库及指定部署目录均无恢复标记 |
| MARKER_ONLY | 部署目录已暂停，所查数据库没有导入隔离记录。可用于核对恢复流程是否仍指向原库 |
| IMPORTING | 已建立隔离，等待数据库导入、迁移和旧意图冻结。恢复进程中断后使用同一备份、目标和服务目录重试 |
| AWAITING_SNAPSHOTS | 旧意图已冻结，正在核验快照。`snapshot_issues` 逐项给出缺失或损坏的类别和内容 ID。从原备份找回对应文件后重试 |
| ISOLATED | 数据库与已引用文件恢复完毕，可以运行只读交易所核对。发送、审批和撤单执行继续暂停 |

`database_fenced` 与 `deployment_marker` 分别反映数据库和本机目录。恢复库的正常组合为 `true` 和 MATCHED。若目录标记丢失或指纹不符，数据库侧仍拒绝发送。状态查询、成交和订单历史可以继续读取。

## 核对备份时点之后的订单与成交

```sh
FIN_DATABASE_URL="$TARGET_DSN" bin/fin-agent -config "$TARGET_CONFIG" review-restored-replay "$REPLAY_SOCKET" "$RUNTIME_DIR"
FIN_DATABASE_URL="$TARGET_DSN" bin/fin-agent -config "$TARGET_CONFIG" reconciliation
FIN_DATABASE_URL="$TARGET_DSN" bin/fin-agent -config "$TARGET_CONFIG" fills
```

`REPLAY_SOCKET` 指向保留原账本的本机回放交易所。恢复出的待审批提案进入 INVALIDATED_BY_RESTORE，冻结版本和审计仍可读取。READY 和 DISPATCHING 进入 SUBMISSION_UNKNOWN，并记录各自的原状态。每个原始 ClientOrderID、意图、预留和已有映射都可追溯。

核对命令按当前周期读取独立的开放及终态订单、逐笔成交、费用和余额。可唯一对应且条款相符的订单能够重新建立映射。重复 ClientOrderID、来源错误、孤立订单、缺失成交或查无原单都会给出差异。可疑映射回滚，原预留继续生效。已证实的成交可先入账，缩减预留还需要按既有账户流程录入一份匹配的新鲜观察，并重新核对。[成交结算规则](replay-fills.md)

证据不足时，命令先输出 JSON，再以 RESTORE_INCOMPLETE 退出。最近的账户结果、`restore_gaps` 和数据库隔离状态也可通过鉴权 `GET /api/reconciliation` 查看。核对成功后恢复库继续保持隔离。正常回放部署若取得独立交易所的重置回执，可另按换期流程显式开账。[换期操作手册](replay-epochs.md) · [阶段状态](milestones.md)
