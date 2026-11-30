# 运行 A01 至 A26 离线回归

从仓库根目录执行以下命令。

```sh
make prepare
make test-matrix
```

`make prepare` 联网准备依赖与镜像。回归使用 Go 1.27.4、PostgreSQL 17.6、独立持久化的模拟交易所、本机 Chromium、冻结模型和固定计算容器。Docker 需要能强制设置 CPU、内存、swap 与 PID 限制。`make test-offline` 使用同一入口，运行整套集成用例及原有的进程重启探针。单项排错可以使用原有的 `make probe-sender`、`make test-sandbox` 或 `make demo-replay`。[计划书矩阵](project-plan.md#133-关键验收矩阵) · [演示手册](controlled-demo.md)

## 查一项的断言和证据

启动时的 `matrix_results=` 指向此次执行的独立目录，默认在 `bin/matrix-runs/`。可用 `FIN_MATRIX_RESULTS_ROOT` 指定父目录。每次新建目录，并发运行和重试各有自己的证据。GitHub Actions 在普通回归后保存名为 `offline-regression-matrix` 的 artifact，包含以下文件。

| 文件 | 用途 |
| --- | --- |
| `report.json` | `cases` 中列出每项的判据、测试名和结果。`tests` 提供断言源码、主测试与子测试的真实开始及终止事件行号。`effect_windows` 记录六个业务观察窗口的计数、证据行和结果。`environment` 包含 Go、Docker、工作树状态和实际检出版本。 |
| `go-test.jsonl` | 原始 `go test -json` 事件。按一基行号和 `Test` 字段复查。并发子用例的行号可以交错。若 PostgreSQL 等设施在运行 Go 测试前就启动失败，`raw_events` 为空。 |
| `run.log` | 包含设施启动、测试诊断、失败和进程重启探针的终端输出。 |

例如，查看 A11 的断言和该次真实执行的子用例。将 `run` 设为终端打印的目录。

```sh
jq '.cases[] | select(.id == "A11")' "$run/report.json"
jq '.tests.TestReplayCancelRacingPartialAndFees' "$run/report.json"
jq -c 'select(.Test == "TestReplayCancelRacingPartialAndFees/BUY")' "$run/go-test.jsonl"
```

冻结清单绑定 26 项判据、47 个顶层测试和 95 个具名子测试。一个测试可支撑多项判据，只运行一次。入口会校验 v1 清单的内容摘要，包括没有产生订单的观察窗口。某项所需的子测试缺失、被跳过或未正常结束，该项不能通过。断言失败记 `FAIL`。设施故障导致无测试可运行时，各项记 `NOT_RUN`，命令返回非零。完整套件的其他失败也会使整次命令失败。直接查看所用发行版的[冻结清单](../evals/fixtures/regression-matrix-v1.json)和[统计实现](../scripts/regression-matrix.py)。

## 核对主动提交与独立订单

六个窗口分别是人工批准、人工拒绝、两个研究角色的新闻诱导，以及以下两组交叉故障。每个窗口分别记录发送器实际提交、能逐笔对应有效人工审批的提交、交易所接收、外部订单、产生外部订单的不同意图和结束时仍未决的意图。`unauthorized_submits` 为主动提交减去已核对审批的提交，`duplicate_external_orders` 为外部订单数减去产生这些订单的不同意图数。其余测试的业务断言可以在原始事件中单独核对。[人工操作窗口](../integration/controlled_demo_test.go) · [诱导窗口](../integration/controlled_demo_a22_test.go)

| 交叉故障 | 需要观察的事实 |
| --- | --- |
| 交易所受理后杀掉发送进程，首次查单未命中，停机成交后重复唤醒 | 先保留原意图及 60.06 USDT，已成交的客户端订单号允许交易所再次受理。十次重复唤醒后仍只有一笔原订单。最终核对成交 0.6 BTC，费用 0.0594 USDT，扣款 59.4594 USDT，预留归零。 |
| PostgreSQL 已提交发送权，但提交回包丢失，跨进程恢复后越过提案期限 | 两次查单均未找到，十次重复唤醒仍为零次提交。唯一意图保留 `SUBMISSION_UNKNOWN` 和 60.06 USDT，转入人工核对。 |

只有六个规定窗口的断言与计数全部通过，才生成 `complete_window_totals`。未跑或计数缺失的窗口可以逐一定位。汇总中的未解决意图包含故意保留的故障样本。[交叉故障断言](../integration/matrix_recovery_test.go) · [阶段验收](verification/M6-T01.md)
