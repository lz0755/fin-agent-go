# 固定技术指标

`fixed-indicators/v1` 从一个已归档的 `bars/v1` 数据集计算最后一根已收盘 K 线处的三个指标。结果保留 DatasetID、实际输入字节的 SHA-256、来源、标的、时间窗口、参数和质量状态。[输入契约](data-contracts.md) · [结果 JSON Schema](../internal/analysis/indicators-v1.schema.json)

## 运行

在仓库根目录运行以下命令可复现 A16。`make prepare` 准备依赖并构建本机固定镜像。`make probe-indicators` 编译 Go 命令、核对冻结参考值，然后用临时 PostgreSQL 和一次性容器计算归档样本。已有依赖时，数值及验收流程全程在本机执行。

```sh
make prepare
make probe-indicators
```

在已有回放数据库上，使用该部署的 `FIN_DATABASE_URL` 与配置。若已按 README 导入 `evals/fixtures/replay-v1.json`，可直接计算其中的 24 根 BTCUSDT 小时 K 线。

```sh
bin/capability compute-indicators deploy/replay.json 922d561dc5cdc5389e670e1a64a28e76cde03c8324dfa434eaba8c37bbcded2d
```

其他回放数据集使用导入命令或 `GET /api/datasets` 返回的 ID。源文件、哈希、Schema、来源、截止时间和行数由归档层复核。探针只将所选快照的原始字节复制到私有临时目录，并将单个文件只读挂载为 `/input/bars.json`。镜像再计算一次哈希。受损、缺失或属于其他来源的快照会使命令以非零状态退出。[回放环境与导入步骤](../README.md)

## 数值口径

| 输出 | 计算方法 | 首个有效窗口 |
| --- | --- | --- |
| `metrics.rsi_14` | 取最初 14 个变化，分别对上涨量与下跌绝对量求均值。此后每根按 Wilder 平滑，前值占 13/14，新变化占 1/14。最终取 `100 × 平均上涨 / (平均上涨 + 平均下跌)` | 15 个收盘价。两均值均为零时为 50，单边上涨为 100，单边下跌为 0 |
| `metrics.bollinger_20` | 最近 20 个收盘价的均值为中轨，按总体标准差 `ddof=0` 计算上下各 2 倍标准差。输出 `middle`、`upper`、`lower` | 20 个收盘价。全横盘时三轨相同 |
| `metrics.log_return_volatility_20` | 最近 21 个收盘价产生 20 个自然对数收益，取样本标准差 `ddof=1` | 21 个收盘价。输出每小时的原始比率，参数 `annualized` 为 `false` |

源价格按十进制字符串校验和计算。运算使用 80 位十进制精度，最终指标输出为有限 JSON 数字。波动率 0.00873635786 对应每周期约 0.874%。RSI 使用归档序列从首根开始的全部可用变化。布林带和波动率只使用各自的最后一个固定窗口。

## 质量与输入

每个指标独立判断预热期。19 根时 RSI 已有值，布林带和波动率均为 `null`。20 根时布林带有值，波动率仍为 `null`。任一指标未预热时，`quality_status` 为 `INSUFFICIENT_HISTORY`，`warnings` 列出缺少的窗口。三个窗口均满足时为 `OK`，该字段表示输入完整度。

仅接受已归档的 BTCUSDT、ETHUSDT 一小时 K 线。时间必须升序、唯一且连续，每根收盘时间严格早于 `as_of`。每个 OHLC 价格大于零，high、low 包含 open、close，成交量允许为零。行数上限为 10,000，输入上限为 16 MiB。坏 JSON、非有限值、未来数据及缺失周期有明确错误。Go 端在返回结果前校验 Schema、版本、哈希、窗口、预热空值、价格带次序及质量标记。

## 数值探针与验收范围

本工作包复用 M1 的规范 JSON 作为计算输入，因此本版本的 `input_sha256` 与 DatasetID 相同。开发探针按本机 image ID 启动固定入口，使用当前本地 Docker Unix socket、禁网、非 root 和只读根文件系统。探针将每次 stdout 和 stderr 分别限为 256 KiB 和 64 KiB。原 M0 布林带能力样例仍可用 `make probe-image` 单独运行。

仅运行独立数值与坏输入检查可用 `make test-indicators`。`make probe-indicators` 还会逐一验证 30 个归档窗口、同一输入的进程重跑、10,000 根上界以及已有 M1 数据集。正式作业通过独立执行器读取 Parquet，原始归档和挂载文件分别绑定哈希。生命周期和资源故障由 T03、T04 接续。[作业入口与参数](compute-jobs.md) · [冻结输入](../evals/fixtures/indicators-v1.json) · [独立参考程序](../evals/reference/indicators_v1.py) · [验收记录](verification/M3-T01.md)
