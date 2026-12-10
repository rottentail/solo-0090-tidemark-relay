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

## 构建与工作流复核

```sh
python3 -m compileall -q relay
python3 -m relay.operator verify
```

复核通过实际 HTTP 服务与临时归档运行，输出可读的观测数据，结束后释放临时资源。可单独运行 `reads`、`transition`、`medium` 或 `interruptions`。自动化测试延期。

## 诊断演练 r017-zcof：发布后 2–3 秒慢收据归因

`drills/r017-zcof/` 留存一次完整的黑盒诊断演练：用样本归档与 `profiles/` 两份策略复现“策略发布成功后同一窗口仍有两笔约 2–3 秒下载收据”，以逐请求证据和“服务策略 / 接收方式”单变量对照区分旧代次在途租约与接收端慢读两种不同成因，并在同进程原地应用 `steady` 后以 8 次完整下载复核（客户端 p95 ≤ 900 ms，实测约 344–390 ms）。

- 诊断结论与当班行动清单：[`drills/r017-zcof/DIAGNOSIS.md`](drills/r017-zcof/DIAGNOSIS.md)
- 可复测编排与证据索引：[`drills/r017-zcof/README.md`](drills/r017-zcof/README.md)
- 一键复跑：`bash drills/r017-zcof/run_drill.sh`（规范化观测写入 `drills/r017-zcof/observations/`）

