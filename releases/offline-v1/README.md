# fin-agent-go 离线候选版

应用提交 `ecd9395be308a43eaf82712dce9d929d9c0233a4`，平台 Linux/amd64，Go 1.27.4。这个版本包含单/双 Agent 研究、人工审批、模拟交易所和本地恢复流程。完整项目的外部验收与发布资格为 BLOCKED。[最终 Gate 与未决条件](GATES.md) · [版本、工具链与原始工件摘要](manifest.json)

## 使用可执行包

从交付 PR 的成功 CI 下载 `fin-agent-go-offline-v1-linux-amd64` 工件。解开 GitHub 的工件 ZIP 后，下面的命令操作其中同名的应用 ZIP。同一运行的独立工件 `offline-candidate-verification` 内有 `result.json`。先用 `sha256sum fin-agent-go-offline-v1-linux-amd64.zip` 对照其中的 `archive_sha256`，然后用普通本机用户在新目录中执行。

```sh
unzip -q fin-agent-go-offline-v1-linux-amd64.zip
cd fin-agent-go-offline-v1-linux-amd64
sha256sum --quiet -c SHA256SUMS
git clone -q source.bundle source
(cd source && sha256sum --quiet -c ../source-files.sha256)
mkdir -p source/bin
cp -p bin/* source/bin/
cp -p web/assets/console.js source/web/assets/
cd source
git rev-parse HEAD
```

最后一行应打印上面的完整应用提交。可执行包内的 `build.json` 记录这次构建的 Go/Node/npm 版本、编译选项及五个程序和控制台资源的 SHA-256。`manifest.json` 另存固定依赖和源版本安装演练的 CI 镜像 ID。Docker 构建生成的本机镜像 ID 按部署机器重新取得。

### 启动持久只读回放

需要可用的本机 Docker Compose v2、Git、Python 3 和清单指定的 PostgreSQL 镜像。在已准备好该镜像的主机上，以下步骤只访问本机。新部署生成一次私有 `.env`。已有部署加载原文件。

```sh
python3 -I -B scripts/init-replay-env.py
set -a
. ./.env
set +a
docker compose -f deploy/compose.yaml up -d --wait
bin/fin-agent migrate
bin/fin-agent import-fixture evals/fixtures/replay-v1.json
bin/fin-agent account
bin/fin-agent serve
```

首次导入的受管净值为 35,000 USDT。HTTP 服务监听 `127.0.0.1:8080`，账户读取使用 `FIN_API_TOKEN`。按 Ctrl+C 停止服务，再运行 `docker compose -f deploy/compose.yaml stop` 保留数据卷。备份、升级、恢复隔离和处理未知订单的步骤在源码的 `docs/operations/README.md`。[应用运行手册](https://github.com/lz0755/fin-agent-go/blob/ecd9395be308a43eaf82712dce9d929d9c0233a4/docs/operations/README.md)

### 使用包内程序演示研究与交易

首次准备锁定依赖与 Docker 镜像时需要联网。完整演示需要支持 CPU、内存、swap 和 PID 限额的 Docker、Node.js 24 及本机 Chrome/Chromium。源码工作目录中的 `make prepare` 准备依赖并生成该主机的镜像 ID，然后直接运行 `sh scripts/demo-console.sh --research`。该脚本调用已经复制的 Go 程序。按终端提示登录 `/console/`，按 `docs/controlled-demo.md` 走完批准、撤单或拒绝。临时演示的本机令牌、账本和独立交易所由启动器创建，Ctrl+C 后回收。[浏览器操作步骤](https://github.com/lz0755/fin-agent-go/blob/ecd9395be308a43eaf82712dce9d929d9c0233a4/docs/controlled-demo.md)

## 只取源码或重建交付包

本目录中的 [source.bundle](source.bundle) 可直接 `git clone`，包含应用提交及其可达的 107 个提交。历史升级基线 `03da2b1` 也在其中。538 份跟踪文件的完整清单见 [source-files.sha256](source-files.sha256)。[快照索引](snapshots.json) 列出默认数据集及 24 份研究样本的行情 ID、新闻 ID、截止时间、分区和输入 SHA-256。[工作包索引](work-packages.tsv) 以解包目录为起点定位源码中的任务和验收材料。

从包含 `releases/offline-v1` 的交付分支仓库根目录运行 `make verify-offline-candidate`，即可离线核对源码、历史、快照、34 个工作包与五份原生 CI 工件。`make package-offline-candidate` 使用已准备的 Go/npm 依赖构建程序，并在解包后用临时 PostgreSQL 实测启动与进程恢复。`make test-offline-candidate` 在同一次打包基础上，再用解包后的程序运行真实浏览器的研究、批准、撤单和拒绝演示。运行记录保存在 `bin/offline-candidate-runs/run-*/`。报告标明本次执行了哪些检查，通过后才输出应用 ZIP。

完整源码包含迁移 001–025、前端和 Go 锁文件、Python wheels 的版本与摘要及固定模型响应。大型工具链、依赖缓存与 Docker 镜像由部署主机在准备阶段提供。[固定输入与费用](https://github.com/lz0755/fin-agent-go/blob/ecd9395be308a43eaf82712dce9d929d9c0233a4/docs/operations/results.md)
