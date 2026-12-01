# 查看研究报告与进度

在回放环境，`research-report RUN_ID` 会按该次研究固定的时点、账户和快照重读证据。输出包括研究状态、工具观察、逐条数值和引用的核验结果、调用成本及最近的事件编号。研究完成后再次读取同一编号，可以查验原始证据是否仍然可用。[报告实现](../internal/research/record/report.go) · [单 Agent 运行与用量](single-agent.md)

## 复现一份无行动报告

在仓库根目录执行。先按 README 设置 `FIN_DATABASE_URL`，使用首次导入演示账户的本机 PostgreSQL。依赖准备可单独执行 `make prepare`。这里改用编号 `baseline-no-action`，让 v2 的新模型夹具使用独立的运行记录。[数据库启动步骤](../README.md#查看第一份回放) · [冻结响应](../evals/fixtures/research-baseline-v1/no-action.json)

```sh
make build
bin/fin-agent -config deploy/replay.json migrate
bin/fin-agent -config deploy/replay.json import-fixture evals/fixtures/replay-v1.json

research_scope=$(mktemp)
python3 - "$research_scope" <<'PY'
import json
import sys
from pathlib import Path

scope = json.loads(Path("deploy/research-replay.json").read_text())
scope["run_id"] = "baseline-no-action"
Path(sys.argv[1]).write_text(json.dumps(scope))
PY
bin/fin-agent -config deploy/replay.json run-research \
  "$research_scope" deploy/research-budget.json \
  evals/fixtures/research-baseline-v1/no-action.json "$PWD/var/replay/compute/executor.sock"
bin/fin-agent -config deploy/replay.json research-report baseline-no-action
rm -f "$research_scope"
```

该样例用报价和归档新闻完成研究，报告为 `COMPLETED / VERIFIED / NO_ACTION`。买一价为 59,999 USDT/BTC。可在 `numeric_claims` 查到报价的调用编号和观察时间。对应引用标记为 `RECONSTRUCTED`。固定模型回报 160 个输入 Token 和 40 个输出 Token，按演示价格计 280,000 纳美元，外部费用为 0。方向样例需要运行固定计算执行器。回读已完成的方向报告只读取原作业回执。[冻结样本清单](../evals/fixtures/research-baseline-v1/manifest.json) · [计算执行器](compute-jobs.md)

## 读取状态与续传

为本机读服务配置至少 32 字节的 `FIN_API_TOKEN`。一个终端运行 `bin/fin-agent -config deploy/replay.json serve`，另一个终端使用同一读令牌。默认地址为 `127.0.0.1:8080`。

```sh
research_url=http://127.0.0.1:8080/api/research-runs/baseline-no-action
curl -fsS -H "Authorization: Bearer $FIN_API_TOKEN" "$research_url"
curl -fsSN -H "Authorization: Bearer $FIN_API_TOKEN" \
  -H "Last-Event-ID: 2" "$research_url/events"
```

首次订阅可省略 `Last-Event-ID`。每条进度事件有一个从 1 起的编号，取断线前最后完整收到的编号续传。事件包含状态、时间和适用的调用编号及原因。常规流程依次出现 `started`、若干 `reserved / settled`、`finished`。显式取消还会记录 `cancel_requested`。迁移前的研究从一个 `snapshot` 开始。服务在等待期间发送心跳，单连接最多 130 秒。收到终态后可以读报告，终态游标重连返回 HTTP 204。游标超前返回 409，格式错误返回 400。其他账户的运行编号返回 404。运行创建和取消使用已有的本机研究命令。[事件迁移](../migrations/023_research_events.sql) · [认证接口](../internal/api/research.go)

## 解读报告

| 字段 | 可以核对的内容 |
| --- | --- |
| `status`、`reason`、`event_cursor` | 原执行终态或当前进度、机器可读原因和读取时的最近事件号。`elapsed_ms` 从服务端开始时间算至终止或本次读取。 |
| `report_status`、`issues` | `VERIFIED` 表示已完成且所用工具、结构化数值和引用通过检查。运行中、失败和证据不足显示 `PARTIAL`。发现来源缺失、绑定或存储结果冲突时显示 `UNVERIFIABLE`，并给出原因。 |
| `observations`、`verified_citations` | 成功工具调用的来源标识。K 线给出 DatasetID，固定指标还给出作业和尝试编号、预热状态。报价和账户给出核验后内容的 SHA-256。新闻给出快照、回执及文章版本。 |
| `checks`、`decision.numeric_claims` | 每条数值必须在指定调用中找到同字段、数值、单位、标的或账户、观察时间。按十进制比较数值，允许等值末尾零。引用回到该次检索可用的具体版本。分母为报告中实际声明或引用数，分母为 0 时无比例。 |
| `decision`、`totals`、`calls` | `summary`、`warnings` 和 `missing` 记录模型的定性表述。v2 将带数字字符的表述退回为失败，量化信息使用结构化声明。方向性结论另需账户、已收盘 K 线和同窗口的合格固定指标。交易提案和审批由业务服务管理。调用记录给出费用、Token 和估算依据。 |

证据不足时可展示 `NO_ACTION` 和缺失项。模型调用失败时只展示已核验的观察及发生的调用。归档丢失后再读一个原本成功的运行，原执行状态仍为 `COMPLETED`，报告标记 `UNVERIFIABLE` 并撤下结论。`research-run` 提供原始研究审计记录。A 层样本用于核对工程行为，模型观点和投资表现需要独立评价。[证据等级](research-evidence.md) · [M4 验收](verification/M4.md)
