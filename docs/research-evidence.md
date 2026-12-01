# 回放新闻与核验引用

`news.search` 返回研究截止时间、归档 ID、证据等级、适用用途、来源局限、证据条目和本次调用的回执。每条证据给出来源、原文链接、内容版本 ID、完整提供方文本的 SHA256、最多 512 个 Unicode 字符的摘录、提取状态和观察时间。发布时间及更新时间保留提供方原值。`UNKNOWN` 和 `PROVIDER_REPORTED` 描述发布日期的可判定性。正文变动即使只发生在摘录之后，也会产生新的证据 ID。[工具参数与服务启动](research-tools.md) · [计划书的新闻契约](project-plan.md#53-新闻证据契约)

## 复现一次引用

在回放数据库导入 README 的示例，并按工具手册启动本机 MCP 服务。下列命令查询一条新闻，把成功调用的回执与引用分开保存，再让新的 `fin-agent` 进程重新核验。默认配置使用 `paper-demo` 账户，需要与服务一致的 `FIN_MCP_TOKEN` 和 `FIN_DATABASE_URL`。[回放启动手册](research-tools.md#运行示例)

```sh
sample_dir=$(mktemp -d)
curl --silent --show-error --fail-with-body http://127.0.0.1:8080/mcp \
  -H "Authorization: Bearer $FIN_MCP_TOKEN" \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2025-11-25' \
  --json '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"news.search","arguments":{"query":"BTC market news","time_range":"day","max_results":1}}}' \
  > "$sample_dir/call.json"
python3 - "$sample_dir" <<'PY'
import json
import pathlib
import sys
root = pathlib.Path(sys.argv[1])
result = json.loads((root / "call.json").read_text())["result"]
if result.get("isError"):
    raise SystemExit(result["content"])
news = result["structuredContent"]
(root / "receipts.json").write_text(json.dumps([news["receipt"]]))
(root / "references.json").write_text(json.dumps([{"evidence_id": news["items"][0]["evidence_id"]}]))
PY
bin/fin-agent -config deploy/replay.json verify-news-citations \
  deploy/research-replay.json "$sample_dir/receipts.json" "$sample_dir/references.json"
```

示例结果为 `RECONSTRUCTED`，可核对的链接为 `https://example.org/fixture/btc`，`available_at` 为空。研究后端只接收模型给出的 `evidence_id` 和可选的 `receipt_id`。多个不同回执都返回过同一版本时，需要指定回执以确定引用的观察。研究后端从自己保存的成功工具调用载入回执，按原研究绑定重读文件和索引，再补入来源、链接、正文哈希、摘录和时间。回执摘要用于内容校验，回执的受信来源是研究进程保存的调用结果。

每批最多 32 条调用回执和 64 条引用，每个输入文件最多 32 KiB。重复的相同回执可重复读取。任一引用未在相应调用的实际返回范围内，整批返回 `INVALID_EVIDENCE_CITATION`。请求、运行、账户、用途、截止时间或返回内容与存档回执不符时，核验失败。文件缺失返回 `SNAPSHOT_MISSING`，文件哈希、来源索引或固定时间损坏返回 `SNAPSHOT_CORRUPT`。核验过程只读取本地 PostgreSQL 和快照目录。事实陈述是否得到该段内容支持属于研究报告阶段的校验。

## 研究用途和时点

`news_use` 是研究绑定文件的可选字段。它由研究服务设置。旧响应若没有回显查询词，使用服务端明确保存的查询绑定。每份搜索绑定可选填 `archive_snapshot_id`，用于指定一份独立、较早且有记录来源的原始响应。时间均为 UTC Unix 毫秒。

| `time_grade` | 可核对的依据 | 适用用途 |
| --- | --- | --- |
| `RECORDED_AT_TIME` | 由本地录制库导入的确切响应版本，抓取时刻在研究截止时刻及之前。`basis_recording_id` 给出原库中的 SHA256，`available_at` 是该次观察时间。 | `POINT_IN_TIME`、`HISTORICAL_RESEARCH`、`ENGINEERING_REPLAY` |
| `ARCHIVE_BACKED` | 指定的较早录制在截止时已可用，较晚录制含相同来源、URL 和完整正文哈希。按早期响应的顺序、日期与内容选取证据。结果同时给出两份回放快照 ID、原始依据 ID、可用时刻和较晚抓取时刻。 | `HISTORICAL_RESEARCH`、`ENGINEERING_REPLAY` |
| `RECONSTRUCTED` | 工程夹具或没有可核对早期版本的事后数据。`available_at` 为空，即使提供方给出了一个更早的发布日期。 | `ENGINEERING_REPLAY` |

旧绑定继续读取截止前的工程夹具。显式选择 `ENGINEERING_REPLAY` 才可查看截止之后抓取的工程重建样本，仍按研究窗口筛选提供方日期，无法定位到窗口的无日期条目会被排除。严格时点用途只接受当时录制。历史研究可以指定两份归档，较晚结果中的新增文章和修订日期无法进入早期视图。若较晚响应缺少被引用的早期正文版本，返回 `EVIDENCE_ARCHIVE_MISMATCH`。这里证明的是提供方当次返回的文本及观察时间，完整出版页面的内容和发布时间仍受来源限制。

## 从本地录制库导入

已有录制时，可将一份经过校验的 `news/v1` 响应复制到独立的回放数据库。录制库与回放库均需执行迁移 021。`FIN_DATABASE_URL` 指向本地回放库，`FIN_NEWS_SOURCE_DATABASE_URL` 指向单独的本地录制库。配置文件提供录制库的模式和持久快照目录。该命令只从源库读取指定新闻，复制后回放可以独立运行。[录制库的保存格式](data-contracts.md)

```sh
bin/fin-agent -config deploy/replay.json import-news-recording deploy/testnet.json "$recorded_snapshot_id"
```

把返回的回放 ID 写入研究绑定中的 `snapshot_id`。要验证一个历史档案版本，再把较早观察对应的回放 ID 填入 `archive_snapshot_id`，设置 `news_use` 为 `HISTORICAL_RESEARCH`。资金、行情和账户继续由回放部署的配置决定。真实外部录制仍待项目的外部验收。

## 早期版本和重放

迁移 021 为旧快照保留升级时已知的版本首次观察时间。新快照在发布其文件索引的同一事务中固定每条版本的首次观察时间。后续补录更早的同版本数据可以改进新观察的记录，已发出的回执仍能复现。旧 `news/v1` 文件及 ID 可直接使用。数据库和快照文件一起保留，恢复时核验所引用的主快照和档案依据。[逐项验收](verification/M4-T02.md)
