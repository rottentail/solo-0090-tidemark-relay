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

要在原进程应用策略，发送 JSON `POST /apply`，带当前 `expected` 代次和 `profile` 对象。`profiles/steady.json` 和 `profiles/conserve.json` 为两种历史版本 1 工作配置，字段与边界保持不变。版本 2 可移植格式用 `capacity` 表达容量、`delivery` 表达块大小与发送间隔，间隔单位显式取 `ms`（仅整数）或 `us`，例如 `profiles/steady.portable.json`。两种格式可混用发布；同语义重复发布返回原代次，微秒间隔按原值精确回读，毫秒非整数或越界输入返回 422 且不改变当前策略。`POST /rollback` 使用 `{"expected":3}` 形式指定当前代次，恢复上一份实际使用的策略文档（保留其格式）。策略为进程内状态。磁盘归档的正常使用契约是封存后只读；摘要核验演练会在临时副本修改样本字节。

```sh
python3 -m relay.operator apply http://127.0.0.1:8167 conserve
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 12 --parallel 4
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 24 --parallel 4 --window-bytes 16384
python3 -m relay.operator drill
```

`traffic` 在真实 HTTP 入口执行，输出客户端收取字节、摘要、起止时刻、代次、状态和前后进程采样。其 `--pace` 参数以秒为单位，在每次客户端读块后等待。不同载荷的记录可以独立对照。`drill` 在隔离临时归档中为每种格式各演练 20 轮，每轮交错一次发布、一次回滚和一个 16 KiB `desk` 窗口，并复核跨格式接单等义、微秒精确表达、非法/越界拒绝、混合新旧格式回滚，以及旧整片交付跨多次变更在同一进程完整结束；合法发布或回滚响应 p95 超过 100 ms 即判失败。完整语义见 [PROJECT_SPEC.md](PROJECT_SPEC.md)。

## 构建与工作流复核

```sh
python3 -m compileall -q relay
python3 -m relay.operator verify
python3 -m relay.operator drill
```

复核通过实际 HTTP 服务与临时归档运行，输出可读的观测数据，结束后释放临时资源。可单独运行 `reads`、`transition`、`medium` 或 `interruptions`。自动化测试延期。
