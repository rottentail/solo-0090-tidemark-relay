# r017-zcof · 潮痕发布前后慢收据诊断演练

本目录是任务 `r017-run-zcof_v43` 的诊断现场：用仓内样本归档（固定种子的
`shelf-amulet` 8 MiB、`shelf-beacon` 8 MiB）和仓内两份策略
（`../../profiles/steady.json`、`../../profiles/conserve.json`）复现
“策略发布成功后，同一观察窗口仍收到两笔约 2–3 秒下载收据”的告警，
并给出按请求对应的归因、单变量对照、换序复核、缺失客户端收据的结论边界，
以及原地处置后的 8 次复核。

**诊断结论与实测数字见 [`DIAGNOSIS.md`](DIAGNOSIS.md)**；下面只说明怎么复跑、
产物是什么、脚本如何组织。

## 一键复跑

```sh
bash drills/r017-zcof/run_drill.sh
```

入口脚本会：

1. `compileall` 检查 `relay` 与本目录脚本；
2. 运行 `r017.py run`：在 `drills/r017-zcof/runs/run-<UTC时间戳>/archive/`
   用 `relay.seed.seed` 播种全新隔离归档；
3. 以 `profiles/conserve.json` 启动**唯一**的 `python3 -m relay` 服务进程
   （自动选择空闲回环端口），记录 PID / `boot_id` / `start_ticks`；
4. 依次执行 T0 原生 traffic 双笔基线、W 告警窗口（内含一次
   `conserve gen1 → steady gen2` 发布与 A1/B1/C/D/W 交错请求）、
   K 单变量对照（策略轴/接收轴 + `operator apply steady` 原地处置到 gen4）、
   S 两轮发起顺序调换、F 处置后 8+8 次完整下载复核与 desk 窗口、
   X 服务端-only 重建；
5. 写 69 项核对（`checks.json`，任一失败退出码非 0），关闭服务进程；
6. 把规范化证据复制到 `observations/`（该目录随仓提交；`runs/` 已 gitignore）。

环境要求：Python 3.11+（开发实测 3.11.2；项目声明 3.12，代码无版本障碍）、
Linux procfs（进程身份/IO 观测）、无第三方依赖。脚本与服务都只监听
`127.0.0.1`。

也可以指定目录：

```sh
python3 drills/r017-zcof/r017.py run \
  --out /tmp/r017-run --publish /tmp/r017-obs --port 8167
```

## 脚本与证据

- `r017.py`：编排器（标准库 + 仓内 `relay.probe.Probe` / `relay.seed.seed`）。
  自有仪器化接收端 `continuous_fetch` 仅用于最终 8 笔的逐块等待观测；
  其余请求使用仓内 `Probe.fetch`（与 `relay.operator traffic` 同一读循环），
  T0 与最终 8 笔原生复核直接以子进程调用 `python3 -m relay.operator traffic`，
  原地处置调用 `python3 -m relay.operator apply steady`。
- `run_drill.sh`：上述一键入口。
- `observations/`：最近一次规范运行（`run-20261210-014543`，69/69 通过）的
  证据副本，文件索引见 `DIAGNOSIS.md` 第 7 节。
- `runs/`：每次运行的完整目录（含 `server.log`、原始 `live-sampler.json`、
  独立归档），不入库；需要历史运行可重新执行入口生成。

## 关键判定口径

- “是否跨过发布”：以服务端交付簿 `admitted_ns/finished_ns` 与变更簿
  `at_ns`（同一 `CLOCK_MONOTONIC`）比较，并与响应头/交付簿的接单代次互证；
- “是否完整实收”：客户端 `length + sha256` 对 `/seals` 承诺，且编排器直接
  重算归档文件（整片全量、窗口按切片、断开腿按实际前缀）；
- “是否接收端中途断开”：客户端 `abandon` 行为/短读与服务端
  `result=client_gone` 双向核对；服务端 `sent` 只计写入套接字的字节；
- p95：`p95_nearest_rank`（n=8 时即最大值），同时给出线性插值与全部样本。
