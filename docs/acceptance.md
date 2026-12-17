# Datamart Relay 实时版验收

[展示页](https://ziaoliu.io/pages/datamart-relay/) · [实时状态](https://ziaoliu.io/pages/datamart-relay/api/status) · [冻结状态](../evidence/live/status-end.json) · [决策和已知边界](../DECISIONS.md) · [运维手册](live.md) · [变更文件](files.txt)

2026-12-16 多伦多。下文时间均为 2026-12-17 UTC。Go 服务构建对应本地提交 `97bf92e8492a`，页面为 `67aba76`。运行环境为单台 Linux ARM64 主机、Docker Compose、Go 1.26.0、franz-go v1.22.4、Confluent Cloud Basic，区域 ca-central-1。官方预警请以 [weather.gc.ca](https://weather.gc.ca/) 为准。

## 1　竞态、集成与构建　通过

```sh
go mod verify
go vet ./...
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build ./...
docker compose up -d --wait --wait-timeout 120
RELAY_TEST_BROKERS=127.0.0.1:19092 go test -race -count=1 -p 1 -v ./...
docker compose stop
```

[默认测试输出](../evidence/live/go-race.txt)及[三节点集成输出](../evidence/live/go-tests.txt)。60 个顶层测试通过，无跳过，原有 17 个，另有 [43 个新增测试的逐文件清单](../evidence/live/tests.md)。本地集群已停止。此前的 [21 个提交独立构建记录](../evidence/live/builds.txt) 覆盖全部服务、页面和只读核对程序。后续提交只加验收脚本、记录与文档。没有对外推送。

## 2　连续运行及真实记录　通过

在部署目录执行 `python3 observe.py`，获取起点和终点的实际状态。用 `./count observations/status-start.json` 和 `./count observations/status-end.json` 按相同口径从 Kafka 最早保留位置读到指定末端。运行 `python3 scripts/window-check.py` 复核本地证据。

- [起点](../evidence/live/status-start.json) 02:58:19.331869728， [终点](../evidence/live/status-end.json) 03:28:29.336621431。1,810.005 秒。每 10 秒一次，[182 次采样](../evidence/live/observations.jsonl)全部显示四个容器健康、时钟同步、Kafka 可用、一个已建立 AMQPS 连接，进程启动时间和提交保持不变。四个服务均保持运行。此方法不能排除两个采样点之间的极短中断。
- [两次独立读取](../evidence/live/count-start.json)与[终点读取结果](../evidence/live/count-end.json)使用 read_committed。以下是当时仍可读取的数据记录。初始 offset 均为 0。终点 `offsets_at` 为 03:28:25.409404847。各通知时间戳、键和必备头部检查均为 0 异常。

| Topic | 分区 | 起点条数 | 终点条数 | 新增 | 终点各分区下一个 offset | lag |
|---|---:|---:|---:|---:|---|---|
| dd.notify.obs | 6 | 6,703 | 21,593 | 14,890 | 3774, 4050, 3412, 3536, 3483, 3338 | 直接读取，6 个 0 |
| dd.notify.alerts | 3 | 2 | 4 | 2 | 0, 0, 4 | fetcher 0, 0, 0 |
| alerts.cap | 3 | 2 | 4 | 2 | 2, 0, 2 | materializer 0, 0, 0 |
| alerts.active | 3 | 8 | 21 | 13 | 11, 11, 7 | 压缩状态流，无消费组 |

`alerts.active` 的 21 条数据包括 4 个生效标识和 17 个防止乱序复活的内部引用键。本次没有 tombstone。末端之和 29 与数据条数之间有 8 个控制位点。取消和过期路径有本地受控测试。

[终点状态](../evidence/live/status-end.json)记录 bridge.forwarded=21699、api.read=21698、fetcher.verified=4、materializer.processed=4、materializer.active=4。各进程每秒发布计数，分区末端另行采样，短时差异随真实流量变化。通过[相同位点边界核对](../scripts/reconcile.py)，14,892 个通知位置、14,892 个 Kafka 确认和 14,892 个 API 读取位置的排序摘要相同，无缺口、无重复。[汇总与摘要](../evidence/live/positions.json) · [窗口检查](../evidence/live/window.json) · [公网状态完整输出](../evidence/live/public-status.json) · [日报](../evidence/live/public-daily.json) · [滚动延迟](../evidence/live/public-latency.json)。

同一位点范围内 14,890 条观测的 bridge 接收至 Kafka 确认 p50 / p95 / p99 为 22.528 / 25.153 / 42.030 ms。警报样本只有两条。滚动时间窗另含调试和停机时段。源端到 bridge 含时钟偏差。Kafka 确认和消费端读到消息是两个 socket 上的独立观测，末段差值可略小于零。这是一次学习演示的实际观测，不能外推到其他负载。

## 3　物化重建　通过

先后两次以 `curl -fsS "$base/alerts/active"` 取值，中间在运行目录执行 `docker compose restart materializer`，等待 5 秒，再执行 `shasum -a 256 evidence/live/active-*.json`。此次故障演练早于连续观测窗口，当时有一条真实 Update。

| 对象 | SHA-256 |
|---|---|
| [重启前 API 数组](../evidence/live/active-before.json) | `3ae9aff48ff174d972f0fbbac5af4b9693af5ba4ea406589d8a6b36bc5b69aba` |
| [重启后 API 数组](../evidence/live/active-after.json) | `3ae9aff48ff174d972f0fbbac5af4b9693af5ba4ea406589d8a6b36bc5b69aba` |
| 两份响应按 identifier 转 map 后各自计算 | `985718b2a1e0bdbfe36793dea658f3e501305a9fd5f4daa0ab3b2d46edc81987` |

[日志](../evidence/live/restore.log.txt)在 02:51:58 显示 `materializer restored from alerts.active rows=1`，其摘要与两次 map 哈希相同。之后最终构建启动时也[恢复了两条](../evidence/live/runtime.txt)。API 与物化进程独立，恢复日志提供了独立核对。Basic 成功执行事务，未降级。重建不依赖本地检查点。

## 4　bridge 停机 120 秒　修复后通过

部署目录运行 [bridge_window.py](../scripts/bridge_window.py)。第一次在 02:47:55 停机后出现旧 pubTime 导致客户端超时的故障，原因与修复见 [DECISIONS.md](../DECISIONS.md)。修复后再停机 120.072 秒。以确认停止 02:52:17.197358 至请求重启 02:54:17.269400 为左闭右开区间。恢复 50 秒后[实测收到 815 条](../evidence/live/bridge-window.json)，其中 814 条观测、1 条警报。窗口内 redelivered=0、duplicate_flags=0。[独立 Kafka 扫描](../evidence/live/count-end.json)用 V02 原文和 sum 查到 0 个额外重复记录。

累计 redelivered=398、duplicates=142、reconnects=10、rejected=78 包含之前的排查与失败重试，连续验收窗口四项增量均为零。早期拒绝无法追回。这次证明持久队列在此次短中断中保留并补送了这批通知，未核实 ECCC 发布总量、最长保留保证或任意故障下的无丢失。

## 5　SSE 连续性　通过

`python3 scripts/resume.py` 在公网运行两路 curl，一路始终在线，另一路断开 60.004 秒后用以下请求续传。该历史游标会滚出窗口，复验脚本自动获取当时的新游标。

```sh
curl -NfsS -H 'Last-Event-ID: dd.notify.obs-2:680' https://ziaoliu.io/pages/datamart-relay/api/stream
```

[输出](../evidence/live/resume.json)含四次心跳。对照及续传均 1,129 条，首条 `dd.notify.obs-5:661`，末条 `dd.notify.obs-1:1004`。顺序相同，0 缺口，0 重复。双方 ID 序列 SHA-256 均为 `ba8b86fd8e20041a6f97e6ed8af39729e9ad4af6cf3867755266ed21976cd5a6`。自动化覆盖磁盘重载、每个游标、过窗重置和连接限额。

## 6　按时回放　通过

`python3 scripts/replay-check.py` 从当时 10 分钟前开始。[实测输出](../evidence/live/replay.json)约 10.60 秒，达到 200 条上限，收到 end 事件。每分区 offset 严格递增。两次读取下载计数均为 1。重放独立读取两个通知主题，不连接 ECCC。实时下载器仍会独立处理新警报。

## 7　页面、故障降级及公网文件　通过

以 Playwright Core 调用 `node scripts/check-page.cjs`、`node scripts/interact.cjs`。在故障演练中实际停止 API，调用 `node scripts/check-page.cjs --offline`，随后恢复 API。普通 HTTP 客户端停机时收到 503。页面显示“实时数据暂不可用”，仍能播放 Lab。

[390px 和 1440px 实测](../evidence/live/browser-live.json)均无横向越界、页面异常或控制台错误，SSE 无须刷新便有新事件。[逐跳选择、回放、暂停、恢复及元数据检查](../evidence/live/interactions.json)和[真实停机检查](../evidence/live/browser-offline.json)均通过。[20 份公网文件](../evidence/live/site.sha256)与本地 SHA-256 一致。使用 Chrome 模拟 CSS 宽度，未做物理手机测试。

## 8　ECCC 使用边界　通过

[182 个进程和网络命名空间样本](../evidence/live/observations.jsonl)的 5671 已建立连接最小和最大均为 1。队列为固定持久队列，broker 接受 `x-expires=86400000` ms，客户端无法看到服务端是否另有更短的策略上限。[NTP 复核](../evidence/live/runtime.txt)为 yes。

`docker compose logs --no-color fetcher` 中[两次 GET](../evidence/live/cap-requests.txt)相隔 175.748 秒，最快相邻请求间隔折算为 0.00569 请求/秒，任意两秒半开区间最多一次。User-Agent 为 `DatamartRelay/1.0 (+https://ziaoliu.io/pages/datamart-relay/)`。复核 [请求构造与校验](../internal/source/notification.go)、[唯一下载器](../internal/intake/fetcher.go)、单元测试和日志，只有允许来源的具体 CAP 文件，目录请求为零。没有下载 SWOB、GRIB 或雷达。

## 9　Confluent Cloud 权限和资源　通过

使用已经存在的 Basic 集群。通过 `confluent kafka topic list`、`confluent kafka topic configuration list`、`confluent kafka acl list` 查看并指定集群。共 [4 个主题、15 个分区](../evidence/live/topics.json)，[保留设置](../evidence/live/topic-settings.json)为 30 天、7 天、90 天、compact。[18 条 ACL](../evidence/live/acls.json)全部 literal，仅四主题、两个组、一个事务 ID。无集群范围授权。

`confluent api-key list --service-account <项目服务账号> -o json` 仅保留非密钥字段，[结果](../evidence/live/key-scope.json)共 1 行，resource_type 为 kafka，resource 为该 Basic 集群，未生成 global key。通过 connect cluster list、tableflow topic list 及该区域的 flink compute-pool list、flink statement list [查得四项均为 0](../evidence/live/other-resources.json)。未创建上述服务，未变更任何集群或治理方案。

## 10　密钥排查　通过，保留一条可复算的历史误报

`RELAY_HOST=<授权的 SSH 主机别名> bash scripts/scan.sh`。Gitleaks 8.30.1 对工作文件、本地诊断和 Docker 日志为 0 命中。服务器直接用实际 key ID 和 secret 做字面比对，运行日志及状态文件 0 命中，密钥文件权限 0600。Git 历史有一个 generic-api-key 命中，指向 a232ccb 的 positions.json 第 9 行。它是 14,892 个位点 ID 的 SHA-256。脚本仅用两份公开位点向量就重算出同值，没有忽略其他规则或改写提交。现字段名为 journal_sha256。见 [原始输出与核验](../evidence/live/scan.txt) 和 [脚本](../scripts/scan.sh)。

## 11　署名和披露　通过

[页面源码](../site/index.html)保留 Datamart Relay、副标题、ECCC 来源与许可、独立学习项目及非官方声明、weather.gc.ca、商标归属和 AI 协助说明。生效表只返回 identifier、sender、msgType、sent、expires、references 数量、url。[公网返回](../evidence/live/public-active.json)没有正文。官网原文链接未改写文件内容。

## 费用与后续

截至 03:28:40 UTC，[账单查询](../evidence/live/billing.json)没有匹配该集群的已出账行，尚不能确认金额为零。以 CLI [区域单价](../evidence/live/price.json)的读写各 0.055 美元/GB 粗算，冻结记录的 value 共 3,199,513 字节，单次等量读写约 0.00035 美元。此估算只说明数据量级，实际还会有头部、重复读取、协议、压缩、容量、保留存储和优惠。按 [Basic 价格规则](https://www.confluent.io/pricing/)核对首个 eCKU 的免费范围，最终以实际账单为准。长期在线会持续产生流量和存储。

无需重新登录或提供密钥。个人掌握和简历归属仍需本人复现确认。未公开仓库、未修改简历、未代投。服务继续运行，第三方上游可用性、镜像时钟、云端保留策略和单机故障仍是运行边界。
