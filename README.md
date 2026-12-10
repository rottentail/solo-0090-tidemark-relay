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

发布前可先做**实时预演**而不触碰正式策略：`GET /profiles` 列出仓内候选档；`POST /preflight` 带 `candidates`（1–4 个完整策略对象）、`horizon_ms`（1–5000，默认 500）与可选 `basis`。响应在同一临界区内给出：观测代次与时点、每个候选档下 beam/desk 当前能否接单及占用原因、时间窗内预计先释放额度的在途流（含点估计与区间，毫秒），以及每条在途流依据实测分块节奏的外推。预演不接单、不改代次。`basis` 可回传某次 `/live` 快照（`captured_ns` 与 `active`）以声明依据时点；只给占用数或依据无法对应到当前在途时，释放判断会明确返回 `unknown` 并说明缺少的依据。

要在原进程应用策略，发送 JSON `POST /apply`，带当前 `expected` 代次和 `profile` 对象。`profiles/steady.json` 和 `profiles/conserve.json` 为两种合法工作配置。`POST /rollback` 使用 `{"expected":3}` 形式指定当前代次。策略为进程内状态。磁盘归档的正常使用契约是封存后只读；摘要核验演练会在临时副本修改样本字节。

```sh
python3 -m relay.operator apply http://127.0.0.1:8167 conserve
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 12 --parallel 4
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 24 --parallel 4 --window-bytes 16384
```

`traffic` 在真实 HTTP 入口执行，输出客户端收取字节、摘要、起止时刻、代次、状态和前后进程采样。其 `--pace` 参数以秒为单位，在每次客户端读块后等待。不同载荷的记录可以独立对照。完整语义见 [PROJECT_SPEC.md](PROJECT_SPEC.md)。

## 构建与工作流复核

```sh
python3 -m compileall -q relay
python3 -m relay.operator verify
```

复核通过实际 HTTP 服务与临时归档运行，输出可读的观测数据，结束后释放临时资源。可单独运行 `reads`、`transition`、`medium`、`preflight` 或 `interruptions`。`preflight` 以介质保护档启动服务，用错开约 330 ms 的两条 8 MiB beam 整片做实载，在「刚接齐」和「首条已发送九成」两个阶段各采 30 次有效预演，并用后续真实接单与结束记录核对容量结论、释放区间（宽度不超过 250 ms）、未知依据工况及发布重叠演练。自动化测试延期。
