# 潮痕 · Tidemark Relay

已封存的海底阵列观测数据持续交付时，可在浏览器核验介质、查看在途读流及进程状态，并在原进程发布或回滚读流策略。项目用于隔离演练，随项目构造的 18 MiB 归档为可复现样本。

## 运行

Python 3.12，无第三方依赖。Linux 支持完整进程观测。macOS 可运行交付服务与页面，Linux 进程计数会显式显示为不可用。

```sh
python3 -m relay --seed
```

打开 `http://127.0.0.1:8167`。目录默认位于 `.tidemark-archive/`，也可通过 `--archive` 指定。`--seed` 只在目录尚未存在时生成样本。Docker 运行时仅在宿主机回环端口发布。

```sh
docker build -t tidemark-relay:local .
docker run --rm -p 127.0.0.1:8167:8167 tidemark-relay:local
```

## 交付与观测

所有 JSON 入口均位于 `/tide/v1`。目录 `GET /seals`，单片 `GET /seals/{key}`，读流 `GET /seals/{key}/bytes?channel=desk&start=251&end=12777`。省略 `start` 和 `end` 可读取整段。`X-Tide-Stream` 是接单序号，`X-Tide-Generation` 是接单代次。`POST /seals/{key}/inspect` 执行一次同步摘要核验。`GET /live`、`GET /deliveries`、`GET /process` 分别观察活动流、近期交付与进程采样。进程累计 `rchar` 包含服务实际读操作，可用前后差值比较相同采样条件下的工作量。Linux `read_bytes` 和 `rchar` 各有独立口径，建议保存原始字段及采样时间。

要在原进程应用策略，发送 JSON `POST /apply`，带当前 `expected` 代次和 `profile` 对象。`profiles/steady.json` 和 `profiles/conserve.json` 为两种合法工作配置。`POST /rollback` 使用 `{"expected":3}` 形式指定当前代次。策略为进程内状态。磁盘归档的正常使用契约是封存后只读；摘要核验演练会在临时副本修改样本字节。

```sh
python3 -m relay.operator apply http://127.0.0.1:8167 conserve
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 12 --parallel 4
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 24 --parallel 4 --window-bytes 16384
```

`traffic` 在真实 HTTP 入口执行，输出客户端收取字节、摘要、起止时刻、代次、状态和前后进程采样。其 `--pace` 参数以秒为单位，在每次客户端读块后等待。不同载荷的记录可以独立对照。完整语义见 [PROJECT_SPEC.md](PROJECT_SPEC.md)。

### 接单等待席与 r013 演练

额度（全局 `slots` 与通道 `beam/desk`）已满时，字节读请求不再立刻收到裸 429，而是进入有界 FIFO 等待席：额度随在途租约结束自然释放、或策略原地发布扩大额度时，等待者按当前代次重新判定并接单；服务端等待预算 420 ms（客户端 500 ms 截止内），超时返回 `429 admission_timeout`（带 `wait_ms/budget_ms`）；等待期间客户端断开会被移出队列，不分配 `X-Tide-Stream` 序号、不占用额度。`GET /live` 新增 `waiting`（等待席快照，含 `position/tag/expected`）、`queue_totals` 与最近 `queue_events`（`enqueue/admitted/timeout/disconnect`）。请求可带 `X-Tide-Wait-Tag` 头用于把客户端记录与队列事件、交付簿按标签对齐。

r013 两轮演练（自然释放轮 + 介质保护→常态原地扩容轮 + 满载超时对照 + 发布前断开探针）由 `relay/drill.py` 在真实套接字上执行，逐请求记录发出/接单响应/末字节三个时刻并独立校验摘要，输出 JSON 与 Markdown 证据包，门槛失败时退出码非零：

```sh
python3 -m relay.drill --label r013-self --out evidence/r013-drill-report.json
python3 -m relay.operator drill --url http://127.0.0.1:8167 \
  --archive .tidemark-archive --out evidence/r013-drill-report-live.json
```

已生成的验收报告与两份证据包见 `evidence/R013-验收报告.md`。

## 构建与工作流复核

```sh
python3 -m compileall -q relay
python3 -m relay.operator verify
```

复核通过实际 HTTP 服务与临时归档运行，输出可读的观测数据，结束后释放临时资源。可单独运行 `reads`、`transition`、`medium` 或 `interruptions`。自动化测试延期。
