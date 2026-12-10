# r017-zcof 诊断结论：策略发布成功后，两笔 2–3 秒下载收据为何仍需不同处置

- 演练编号：`task/r017-run-zcof_v43`（分支 `task/r017-run-zcof_v43`，基线提交 `c422cef`）
- 演练时间（UTC）：2026-12-10 01:45:43 起；观测运行目录 `drills/r017-zcof/runs/run-20261210-014543/`
- 规范化证据副本：`drills/r017-zcof/observations/`（随仓提交；一键复现：`bash drills/r017-zcof/run_drill.sh`）
- 被测服务：仓内 `relay`（Python 3.11.2 实际运行，代码兼容；目标版本 3.12），单进程 PID **3541**，
  `boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d`，`start_ticks=16236415`，全程未重启
- 样本归档：`relay/seed.py` 固定种子生成的隔离归档；`shelf-amulet` 为 8 MiB（8,388,608 B），
  SHA-256 `79f3f79d4bb02dfa1bffdeeacc9ca516753573d31e39bc1d79178f07df43565f`，归档文件全量重算一致
- 自动核对：**69/69 项通过**（`observations/checks.json`）；统一逐请求台账 41 行（`observations/timeline.csv`）

## 结论速览

1. **发布确实生效了**。演练中同进程内完成三次策略代次推进：`gen1 conserve`（启动选定）
   → 窗口内发布 `steady` 得 **gen2**（变更簿 `1→2`）→ 对照需要临时发布 `conserve` 得 **gen3**
   → 原地处置用仓内 `operator apply steady` 得 **gen4**（变更簿 `3→4`）。`/live` 当前代次、
   `/apply` 响应、变更簿三者一致，且代次单调。
2. 告警窗口里**两笔耗时重叠（重叠 1.730 s）、都落在 2–3 秒带的完整下载，成因不同、处置相反**：
   - **A1（serial 3，2309.2 ms，接单代次 1）**：发布前已按 `conserve` 接单，代次与块节奏在
     接单临界区固定，发布后仍按旧策略的 32 KiB 块、8 ms 停顿交付完。慢在**服务端旧代次租约的
     节奏**。处置：**不要再改策略**，等旧租约自然排空，用 `/live` 确认 gen1 在途归零即可。
   - **B1（serial 4，2727.6 ms，接单代次 2）**：发布后按 `steady`（64 KiB、1 ms）接单，
     但**接收端自己每读 64 KiB 停顿 20 ms**（与 `traffic --pace 0.02` 等价），128 次读的停顿
     下限就是 2.56 s。慢在**接收方式（慢消费者）**。处置：**改接收端读法**（去掉 `--pace`、
     连续读/加大读块、排查接收主机与网络），服务策略不动，再用同代次快读复核。
3. 同一窗口还交错安排了：3 笔发布后亚秒级收完的新请求（C1/C2/C3，286–325 ms）、
   1 笔只收 4096 B 即带 RST 断开的请求（D1，服务端记 `client_gone`）、
   1 笔独立 `desk` 通道窗口（W1，206/12526 B，文件切片摘要一致）。
4. 单变量对照把两条因果链分别隔离（策略轴 6.74×、接收轴 7.89×）；把同构混合批次的**发起顺序
   调换后重跑一轮**，分类计数与逐笔归属完全一致，判定规则可用于后来的收据。
5. 原地处置（同 PID 应用 `steady` → gen4）后，8 次完整下载复核：仓内 `traffic --count 8
   --parallel 4` 客户端 **p95（最近秩，n=8 即最大值）= 343.7 ms**；仪器化逐块读取的 8 笔
   **p95 = 389.9 ms**、单次读等待最大 9.8 ms（持续读取无停滞）；8 笔全部 gen4、8 MiB 实收、
   SHA-256 与封存一致、服务端 `complete/sent=expected`、无中途断开。门限 900 ms 余量充足。
6. 即使客户端收据全部缺失，服务端 `/deliveries` + `/live` 变更簿 + `/process` + 发布审计仍能
   确认发布事实、每笔接单代次、是否跨过发布、服务端结局与进程身份；但**对端实收字节/摘要、
   客户端耗时与读法、断开时实收量、客户端 p95 无法成立**（见第 5 节与
   `observations/server-only-reconstruction.json`）。

---

## 1. 复现设计：用样本归档与仓内两份策略搭出同一个告警窗口

仓内两份策略的节奏参数（`profiles/steady.json`、`profiles/conserve.json`）对 8 MiB 整片给出
截然不同的服务端节奏下限，这正是“2–3 秒收据”的来源之一：

| 策略 | chunk | pause | 8 MiB 块数 | 服务端停顿下限 | 实测快接收整片 |
| --- | --- | --- | --- | --- | --- |
| `conserve`（介质保护） | 32768 | 8 ms | 256（末块后不停） | 255×8 ms ≈ **2.04 s** | T0：2240.4 / 2275.5 ms；A1：2309.2；K3：2293.0 |
| `steady`（常态交付） | 65536 | 1 ms | 128 | 127×1 ms ≈ 0.13 s（本机 `sleep(1ms)` 实际调度约 2–3 ms/次） | K1：340.0；F8 traffic：248–344；F8 仪器化：310–390 |
| `steady` + 客户端每块停 20 ms | 65536（客户端读块） | 客户端 pace 20 ms | 128 | 128×20 ms ≈ **2.56 s** | K2：2683.4；B1：2727.6；换序轮 2702–2776 |

机制上，代次与策略在**接单临界区**固定：`Coordinator.admit` 持锁调用 `Leases.acquire`
（`relay/coordinator.py:18`、`relay/leases.py:29`），`transfer` 在回复头写入
`X-Tide-Generation: lease.revision.generation`（`relay/transfer.py:12-18`）；
`Coordinator.change` 与接单共用同一把锁（`relay/coordinator.py:35`、`relay/revisions.py:22`），
所以“切换”与“接单”没有半切换窗口，但**已存在的 lease 始终持有创建时的 `revision.profile`**，
缩减额度也只阻止新接单、在途交付继续（README 业务模型第 2 条）。这就是“当前代次已是新策略、
旧流仍按旧节奏跑完”的契约行为，不是发布失效。

本次编排（全部由 `drills/r017-zcof/r017.py` 执行，时间均为同一台 Linux 的
`CLOCK_MONOTONIC`；客户端/服务端时钟中位偏差 14 µs，跨进程排序另以服务端时钟字段为准）：

| 阶段 | 服务代次 | 动作 | 产物 |
| --- | --- | --- | --- |
| T0 基线 | gen1 conserve | 原生 `traffic --count 2 --parallel 2`，两笔同时发起、默认快读 | `traffic-conserve-pair.json` |
| W 告警窗口 | gen1→**gen2 steady** | A1 先发起并等到已交付 ≥2 MiB；在 A1 在途时发布 P1；发布后立刻交错发起 B1（慢读）、C1/C2/C3（快读，延迟 +0.10/+0.70/+1.00 s）、D1（abandon，+0.25 s）、W1（desk 窗口，+0.45 s） | `alert-window.json`、`shift-aggregate-view.json`、`live-sampler.json` |
| K 对照 | gen2 / gen3 / gen4 | K1 gen2 快读；K2 gen2 仅改慢读；发布 conserve→gen3 后 K3 同一快接收；再用 `operator apply steady` 原地处置→gen4 | `contrasts.json` |
| S 换序 | gen4 steady | 两轮同构 6 请求批次，发起顺序整体调换 | `order-swap.json` |
| F 复核 | gen4 steady | 原生 traffic 8 笔并发 4 + 仪器化 8 笔并发 4（逐块间隔）+ 1 笔 desk 1 MiB 窗口 | `final8-traffic.json`、`final8-tracked.json` |
| X 补缺 | — | 剔除全部客户端收据，仅用服务端快照重建归因 | `server-only-reconstruction.json` |

各接收端读法与开始时刻都是显式选择并记录在案的：快读腿使用仓内 `relay/probe.py` 的
`Probe.fetch` 默认 64 KiB 连续读；慢读腿传 `read_delay=0.02`（与 `traffic --pace 0.02`
同一代码路径）；断开腿用 `abandon=True`（读 4096 后 `SO_LINGER(1,0)` 关闭，见
`relay/probe.py:66-71`）；最终仪器化腿用 `r017.continuous_fetch` 额外记录每次 `read`
调用等待时长。

---

## 2. 当班视角：只看聚合耗时与 `/live` 当前代次，哪里无法判断

值班员当时手里只有两类实测值（本演练的对应物固化在 `observations/shift-aggregate-view.json`）：

- 同一观察窗口两笔慢收据的客户端耗时：**2309.2 ms 与 2727.6 ms**（聚合 min/max/mean
  = 2309.2 / 2727.6 / 2518.4 ms，区间重叠 1.730 s，整体跨度 3.307 s）；
- 发布确认：`POST /apply` 返回 200、代次 2；随后 `GET /live` 的 `current` 为
  **gen2 / 常态交付 / chunk 65536 / pause 1 ms / slots 8 / beam 6 / desk 4**，变更簿有
  `1→2` 事件。

这两项都是真的，但它们是**两个不同时间切面的聚合量**，拼不出逐请求的归属，因此以下五点
**无法判断**：

1. **无法判断慢收据是发布前接的单还是发布后接的单**。`/live.current.generation` 只描述
   “现在新接单用哪份策略”；它不回溯已在途租约。两笔收据的响应头里其实各带
   `X-Tide-Generation`（A1=1、B1=2），但只看聚合耗时和当前代次不会把它们与发布时刻对齐。
2. **无法区分慢在服务端节奏还是接收端读法**。`conserve` 的服务端停顿与客户端 20 ms 慢读
   都能产出 2–3 秒、甚至都能完整收完 8 MiB 的收据；聚合耗时对这两种成因没有判别力。
3. **无法确认实收是否完整**。耗时与代次都不含字节数和摘要；2–3 秒的收据也可能是截断、
   卡住或断开后的结果。
4. **无法判断接收端是否中途断开、额度是否释放**。断开在聚合视图里可能表现为一笔“很快结束
   的异常”或根本不在批量统计里。
5. **无法决定要不要再改服务策略**。此时再发一次 `steady` 对相同内容是幂等空操作
   （`relay/revisions.py:30-35`：profile 相等时返回原代次、不追加变更）；而把策略改回
   `conserve` 会把 2.04 s 量级的服务端节奏**强加给之后所有新接单**——对照 K3 已实测。

换句话说：**“发布成功”与“窗口里仍有慢收据”可以同时为真**，因为慢收据的成因可能位于
发布动作管辖范围之外（旧租约的历史策略、接收端自身的读法）。

---

## 3. 按请求对应的证据：把每笔收据对齐到接单代次、发布时刻与实收摘要

### 3.1 证据三联与时钟口径

每笔请求都可以用四类独立记录对账（`observations/per-request-audit.json`、`timeline.csv`）：

- **客户端收据**：状态、`X-Tide-Generation`/`X-Tide-Stream` 响应头、实收字节、实收
  SHA-256、客户端起止单调时标与耗时（`relay/probe.py` 的 `Receipt`）；
- **服务端交付簿** `/deliveries`：同一 serial 的接单代次、通道、`expected/sent`、结局
  `complete/client_gone/io_error`、服务端 admitted/finished 时标与计时段
  （`relay/delivery_log.py:10`）。注意 `sent` 是 `wfile.write` 成功后累计的“交给套接字
  的字节”，**不等于对端已接收**（README 业务模型第 2 条）；
- **运行态轨迹** `/live` 50 ms 采样：`current` 代次/策略与每个在途 lease 的
  `serial/generation/sent/admitted_ns`（`observations/live-sampler.json`，63 个相关轨迹点）；
- **变更簿与进程采样**：`changes` 的 `from/to/at_ns`，以及 `/process` 的 PID、
  `boot_id`、`start_ticks` 与累计 I/O。

跨进程时标同机同内核 `CLOCK_MONOTONIC`，本次客户端/服务端时钟中位偏差 14 µs；而
“是否跨过发布”的权威判定直接使用**服务端同一时钟**的 `admitted_ns < change.at_ns <
finished_ns` 与接单代次，不依赖客户端对时。

### 3.2 告警窗口逐笔实测（规范运行）

| 腿 | serial | 接单代次 | 客户端耗时 | 实收/摘要 | 服务端结局 | 跨过 P1? | 判定 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **A1** 旧代次快接收整片 | 3 | **1** | **2309.236 ms** | 8,388,608 B，摘要=封存 | complete，sent=8,388,608 | **是**（`gen1→gen2@…29141`） | `slow_server_pinned_old_generation` |
| **B1** 新代次慢读整片 | 4 | **2** | **2727.556 ms** | 8,388,608 B，摘要=封存 | complete，sent=8,388,608 | 否（接单晚于变更） | `slow_receiver_read_pacing` |
| C1 发布后预算新请求 | 5 | 2 | 317.001 ms | 完整、摘要一致 | complete | 否 | `fast_budget_complete` |
| C2 发布后预算新请求 | 8 | 2 | 286.154 ms | 完整、摘要一致 | complete | 否 | `fast_budget_complete` |
| C3 发布后预算新请求 | 9 | 2 | 324.938 ms | 完整、摘要一致 | complete | 否 | `fast_budget_complete` |
| D1 少量字节断开 | 6 | 2 | 0.817 ms | 仅 4096 B，= 文件前 4096 B 摘要 | **client_gone**，sent=65536 < 8 MiB | 否 | `receiver_disconnect_after_few_bytes` |
| W1 独立 desk 窗口 | 7 | 2 | 1.241 ms | 12,526 B；`bytes 251-12776/8388608`；摘要=`7cde098d…e9f612`= 文件切片 | complete，channel=desk | 否 | `desk_or_window_complete_verified` |

两笔慢下载的时间区间重叠 **1.730 s**（A1 `[start, +2.309s]`，B1 在发布返回后立即发起、
持续 2.728 s），满足“至少两笔耗时重叠的完整下载出现在同一次发布前后”。

采样轨迹保留了最关键的一帧（`alert-window.json.generation_transition_trace`）：驱动轮询在
A1 的 `sent` 恰好达到 **2,097,152 B（2 MiB）** 时放行发布（`a1_gate`）；P1 变更事件
`1→2` 的服务端时标为 `162367198729141`，A1 接单于 `162366621770453`、结束于
`162368929826081`（发布后仍交付约 1.94 s），B1 接单于 `162367200636401`（发布后
约 19 ms）。发布生效后的采样帧显示 `current_generation=2 / 常态交付`，而 serial 3（A1）
仍以 `generation=1` 挂在 active 中，`sent` 沿
`2,260,992 → 2,424,832 → 2,621,440 → 2,818,048 → 2,981,888 …` 持续增长；
同一时刻 serial 4（B1，gen2）的 `sent` 从 983,040 增长到 2,752,512，
serial 5（C1，gen2）也已进入在途列表。这直接证明：**代次切换发生在临界区，
但旧租约按旧策略继续交付，且两条慢流在同一窗口并行**。

T0 基线（发布前的原生 `traffic --count 2 --parallel 2`）给出告警的原始签名：serial 1/2
均 gen1，耗时 2240.444 / 2275.543 ms，均完整且摘要一致，命令墙钟 2329.586 ms，
traffic 自带的前后 `/process` 身份断言通过。这与值班员最初用 `traffic` 看到的“两笔约
2–3 秒收据”同构。

### 3.3 两笔慢下载为何需要不同处置

**A1 类——服务端旧代次租约，处置对象是“时间”而不是“策略”。**
A1 在 gen1（conserve）接单，其 lease 固定了 32 KiB/8 ms 的交付节奏；2.31 s 与该策略的
块数×停顿（约 2.04 s 下限）及 T0/K3 的同类实测一致。它完整实收、摘要正确、服务端
`complete`。发布 P1 对它无能为力（也不应能改变在途租约——这是代次归属可审计的前提）。
当班动作：

- 不发布、不回滚、不重启进程（重启反而会用启动选定策略改变状态，且破坏本次身份连续性）；
- 每 0.5–1 s 查 `/live`，确认 active 中 `generation=1` 的 beam 租约随完成归零
  （8 MiB conserve 单笔约 2.2–2.8 s，两笔并发还受 beam 额度 2 约束）；
- 在值班记录里把该收据标注为“发布前接单、跨发布完成的旧代次流”，而不是“发布失败证据”；
- 额度在 `finally` 的 `Coordinator.finish` 中释放（`relay/transfer.py:36-37`），
  下一批新单立即按 gen2 的 6/4 通道额度接纳。

**B1 类——接收端慢读法，处置对象是“客户端/链路”而不是服务策略。**
B1 接单代次已经是 gen2 steady，服务端配置是 64 KiB/1 ms；它的 2.73 s 与其客户端
20 ms/块的读停顿精确对应（128×20 ms≈2.56 s 下限，K2 同条件 2683 ms 复现）。服务端
交付簿的计时段也偏长，是因为客户端不及时读会让 TCP 发送缓冲满、`wfile.write` 阻塞
形成背压——这正是 README 强调“套接字字节不等同对端已接收”的原因；但单变量对照
（第 4 节）证明把接收读法改回默认快读、服务策略不动，同代次整片立刻回到 0.3 s 量级。
当班动作：

- 让发起方去掉 `traffic --pace`（或设为 0），使用默认 64 KiB 连续读；若接收端有
  限速/逐块休眠/小读块或 CPU 调度问题，在接收主机侧排查；
- 用一笔**同一当前代次**的默认快读整片复核（即第 6 节 F8 做法），要求耗时回到预算内；
- 不要把这类收据当成服务端策略慢的证据去改 `profiles` 或再次发布。

**D1 类与 W1 类的附带结论。** D1 是接收端主动断开（4096 B 后 RST），服务端分类
`client_gone`、租约释放，属于中断而非交付完成（交付簿语义：中断不当作完成）；若业务
需要该片段，应改用窗口/续读重新请求并核对摘要（仓内 `verify interruptions` 同构）。
W1 证明 `desk` 通道有独立额度（steady 下 desk=4），在 beam 慢流交错期间仍以 1.2 ms
完成精确窗口且摘要与归档切片一致，值班核查通道不受影响。

---

## 4. 分开改变两个变量的对照，以及调换发起顺序的复核

### 4.1 服务策略轴（接收端固定为默认快读）

| 腿 | 代次/策略 | 接收读法 | 耗时 | 结果 |
| --- | --- | --- | --- | --- |
| K1 | gen2 `steady` | 快读 | **340.024 ms** | 完整、摘要一致 |
| K3 | gen3 `conserve`（对照中原地发布） | 与 K1 完全相同的快读 | **2293.044 ms** | 完整、摘要一致、服务端 complete |

仅改变服务策略，耗时放大 **6.74×**，并落在 2–3 s 带。这独立复现了 A1 的成因：
**服务端策略节奏（且被旧租约固定到发布之后）足以单独制造慢收据**。

### 4.2 接收方式轴（服务策略固定为 gen2 `steady`）

| 腿 | 代次/策略 | 接收读法 | 耗时 | 结果 |
| --- | --- | --- | --- | --- |
| K1 | gen2 `steady` | 默认快读 | **340.024 ms** | 完整 |
| K2 | gen2 `steady` | 每 64 KiB 停 20 ms | **2683.398 ms** | 完整、摘要一致 |

仅改变接收读法，耗时放大 **7.89×**，同样进入 2–3 s 带。这独立复现了 B1 的成因：
**新代次、正确服务策略下，慢消费者足以单独制造慢收据**。两条轴的干预实验说明：
不做对照而只看“两笔慢收据 + 当前代次”，会把两种需要相反动作的问题误判成同一个
“发布无效”。

### 4.3 调换发布后请求的发起顺序再核对一次

原地处置得到 gen4 steady 后，编排了两个请求集合完全相同、发起顺序相反的混合批次
（每轮 2 笔慢读整片 P、2 笔快读整片 F、1 笔 4096 B 断开 D、1 笔 desk 100000 B
窗口 W；并发上限与额度均未触发 429）：

- **顺序 A（`SWAPA`，慢读最先发起）**：标签计数
  `{slow_receiver_read_pacing:2, fast_budget_complete:2,
  receiver_disconnect_after_few_bytes:1, desk_or_window_complete_verified:1}`；
  P1=2708.057、F1=317.051、D1=0.786（4096/`client_gone`/sent=65536）、
  W1=5.58（摘要一致）、F2=306.692、P2=2775.991 ms。
- **顺序 B（`SWAPB`，整体换序：快读最先，desk 与断开位置互换）**：标签计数
  **完全相同**；F1=361.098、P1=2701.814、W1=5.33、D1=0.983、P2=2728.12、
  F2=328.749 ms，全部 gen4、摘要/结局核对通过。

机器核对项 `SWAP-a-labels`、`SWAP-b-labels` 及 24 个逐笔阈值/摘要检查全部通过。
因此归因规则不依赖请求发起顺序或线程调度，可用于**后来的收据**。

### 4.4 给当班的后续收据判定 runbook

对任意一笔新收据（或一批 `traffic` 输出），按序处理：

1. 取响应头 `X-Tide-Generation`（traffic 收据的 `generation` 字段）与 `X-Tide-Stream`，
   不要只看耗时；
2. 用 `GET /live` 的 `changes`（最近 24 次）还原发布时序：把该 serial 在
   `GET /deliveries` 中的 `admitted_ns/finished_ns` 与变更 `at_ns` 比较，判定是否
   “接单在旧代、完成跨发布”；
3. 核对 `status/length/sha256` 与 `/seals` 承诺摘要（窗口还要核对 `Content-Range`
   与文件切片）；服务端记录 `result` 区分 `complete/client_gone/...`；
4. 读取该接收端的实际读法：是否带 `--pace`、读块大小、是否主动 abandon；
5. 按规则归类：
   - 旧代次（对应 conserve 等慢节奏 profile）+ 快接收 + 完整 →
     **旧租约服务端节奏**：等排空，不改策略；
   - 当前快策略代次 + 慢读法 + 完整 → **接收端慢读**：修接收端，同代次快读复核；
   - 当前快策略代次 + 默认快读仍 > 预算 → 才怀疑服务端/主机争用（用 `/process`
     的 rchar/read_bytes/RSS/线程与 `POST /inspect`、同条件对照重读定位），
     本演练的对照已排除这条分支；
   - 短字节 + `client_gone` → 接收端断开，按窗口重取并核摘要；
6. 只有在第 5 步出现“新代次 + 快接收 + 仍慢”的证据时，才考虑调整服务策略，且必须带
   `expected` 代次发布、保留预期配置；
7. 每次处置后用 `traffic --count 8 --parallel 4`（并发不要超过当前 `beam` 额度；
   steady 为 6，8 笔用并发 4 分两轮）复核 p95 ≤ 900 ms 与全量摘要。

---

## 5. 缺失客户端收据时，哪些结论仍然成立

`observations/server-only-reconstruction.json` 刻意只使用服务端入口（`/deliveries`、
`/live`、`/process`）与发布审计，对本次全部 41 条交付记录重建：`totals =
{complete: 38, client_gone: 3}`（3 笔断开正是 D1、SWAPA-D1、SWAPB-D1），变更簿含
`1→2、2→3、3→4`。

**没有客户端收据也能成立的结论：**

- 发布是否成功、当前生效代次与策略内容：`/apply` 响应、`/live.current`、`changes`
  三方互证；重复发布相同内容返回原代次、不增变更；
- 每笔请求的接单代次、通道、片段、serial：交付簿在接单临界区固定写入，不可被后续发布
  改写；
- 每笔是否实际跨过某次发布：服务端同一时钟的 admitted/finished 与变更 at_ns 比较；
- 服务端侧结局与额度生命周期：`complete`（且 `sent==expected`）/`client_gone`/
  `io_error`/429 计数，以及结束即释放租约；
- 进程启动身份与累计工作量：PID、`boot_id`、`start_ticks` 证明同一进程；
  `rchar` 是全进程累计（含前台流、核验、采样本身），本次两段 traffic 窗口的 rchar
  增量分别为 16,777,636 B（≈2×8 MiB + 420 B 元数据）与 67,109,289 B
  （≈8×8 MiB + 425 B），与载荷规模吻合；`read_bytes` 增量为 0 是因为样本刚由种子
  写入、仍在页缓存，正好说明 `rchar` 与 `read_bytes` 口径不同、需同时保存原始字段；
- 旧代次慢流的**服务端策略归因**：当记录代次对应 conserve（参数在仓内 profiles 与
  发布审计中可查）且结果 complete、耗时进入慢带时，节奏成因成立。

**没有客户端收据就不能成立的结论：**

- 对端**实际实收**字节与 SHA-256：服务端 `sent` 只到套接字；本次所有“完整”判定的
  摘要闭环都依赖客户端收据或编排器直接读文件的独立核对；
- 客户端观测耗时、读块节奏与 `--pace` 配置：gen4/gen2 steady 下 2–3 秒完整慢收据的
  **接收端成因**无法仅靠服务端时长锁定（慢消费者造成的 TCP 背压同样会拉长服务端
  计时段；重建文件中对这类行的归因明确标注为“需客户端收据或对照重读”）；
- 断开瞬间对端收到多少字节（D1 的 4096 与 RST 行为来自客户端 `abandon` 收据）；
- 端到端 p95（900 ms 门限是客户端指标）；
- 交付簿仅留最近 256 条、变更簿最近 24 条：若记录已驱逐，逐请求归属只能依据事前归档
  的快照或累计 Counter——本演练已把完整快照与台账固化进 `observations/`。

---

## 6. 原地处置与 8 次完整下载复核

**处置（原地、同进程、不重启）**：对照确认策略轴后，通过仓内值班工具执行
`python3 -m relay.operator apply http://127.0.0.1:<port> steady`
（`observations/contrasts.json.remediation_cli`），退出码 0，标准输出
`{"generation": 4}`；`/live` 确认 current 为 gen4 / 常态交付，变更簿记录
`3→4`（at_ns 162374999067405）。整个演练只有这一个服务进程（PID 3541），起止
`/process` 与两次 stock traffic 的 before/after 采样中 `pid/boot_id/start_ticks`
全部相等（`observations/process-identity.json`，`consistent=true`）。

**复核 A——仓内原生 `traffic`，`--count 8 --parallel 4`**
（`observations/final8-traffic.json`）：8 笔收据全部 `status=200`、
`generation=4`、`length=8388608`、SHA-256 等于封存摘要；耗时升序
`[248.115, 260.351, 261.443, 277.821, 287.935, 312.411, 317.171, 343.666]` ms，
最近秩 p95（`ceil(0.95×8)=8`，即最大值）**343.666 ms ≤ 900 ms**；
traffic 内置的同进程断言通过。

**复核 B——仪器化 8 笔（并发 4，逐块等待观测）**
（`observations/final8-tracked.json`）：耗时升序
`[309.694, 312.255, 321.484, 322.224, 382.230, 386.092, 387.313, 389.894]` ms，
最近秩 p95 **389.894 ms ≤ 900 ms**（线性插值 p95 388.991 ms）；每笔 128 个
64 KiB 读块、单次 `read` 调用等待最大值全组 **9.807 ms**（无持续性停顿）；
8 笔均 gen4、8 MiB、摘要与归档文件一致、服务端 `complete` 且 `sent=expected`、
其服务端 admitted/finished 均晚于 `3→4` 变更，**没有一笔跨过发布、没有一笔中途断开**
（逐笔检查 `F8-tracked-F8-01..08` 与 `F8-all-per-leg`）。

**desk 与整片摘要核对**：处置后追加一笔 `desk` 通道 `shelf-beacon` 窗口
`[0, 1048576)`：206、1,048,576 B、`Content-Range: bytes 0-1048575/8388608`、
gen4、47.19 ms，实收摘要与归档文件该 1 MiB 切片独立重算一致
（`F-W-desk`）。连同告警窗口 W1 与换序两轮的 W1（100000 B 切片），
**演练中所有已接单 desk 窗口与所有正常读完的整片均逐笔核对了实收摘要**，
`timeline.csv` 的 `file_digest_match` 列全部为 `True`（断开腿核对的是实际收下的
4096 B 前缀摘要）。

---

## 7. 可复测方法与仓库产物

一键复现（自动播种全新隔离归档、启动唯一服务、跑完全部阶段、关闭服务并发布证据）：

```sh
bash drills/r017-zcof/run_drill.sh
# 或直接：
python3 drills/r017-zcof/r017.py run \
  --out drills/r017-zcof/runs/run-$(date -u +%Y%m%d-%H%M%S) \
  --publish drills/r017-zcof/observations
```

脚本只依赖标准库与仓内 `relay` 包；每次运行生成新的时间戳目录，`observations/`
保留最近一次规范运行的证据副本；69 项核对任一失败时脚本以非零码退出。
运行时归档与 `runs/` 已在 `.gitignore` 中排除（归档可用固定种子随时再生，
三份样本摘要由 `relay/seed.py` 的 `random.Random(key)` 固定）。

也可以手工按原型分步复核（服务端在演练脚本结束后会关闭；手工时另起一个）：

```sh
python3 -m relay --seed --archive /tmp/r017-manual/archive \
  --profile profiles/conserve.json --port 8167
# 另一终端：
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 2 --parallel 2   # 2 笔 ~2.2s gen1
python3 -m relay.operator apply  http://127.0.0.1:8167 steady                    # 发布成功 -> gen2
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 1 --pace 0.02    # 新代次但 ~2.7s（接收端慢）
python3 -m relay.operator traffic http://127.0.0.1:8167 --count 8 --parallel 4  # 复核 p95
curl -s http://127.0.0.1:8167/tide/v1/live | python3 -m json.tool
curl -s http://127.0.0.1:8167/tide/v1/deliveries | python3 -m json.tool
curl -s http://127.0.0.1:8167/tide/v1/process | python3 -m json.tool
```

`observations/` 文件索引：

| 文件 | 内容 |
| --- | --- |
| `run-manifest.json` | 运行元信息、Python/平台、git HEAD、端口、PID、阈值、核对汇总 |
| `process-identity.json` / `clock-calibration.json` | 起止进程身份（PID/boot_id/start_ticks）与跨进程时钟偏差 |
| `traffic-conserve-pair.json` | 原生 traffic 双笔基线完整输出（含前后进程采样） |
| `shift-aggregate-view.json` | 当班聚合视角与“仅凭两项实测无法判断”的清单 |
| `alert-window.json` | 核心窗口全部腿的三联证据、发布事件、重叠量、/live 轨迹 |
| `live-sampler.json` | 50 ms `/live` 原始采样（代次切换与旧租约在途证据） |
| `contrasts.json` | 策略轴/接收轴对照、conserve 发布与 steady 原地处置 CLI 记录、比值 |
| `order-swap.json` | 发起顺序调换的两轮同构批次与分类计数 |
| `final8-traffic.json` | 原生 traffic 8 笔复核原始输出与 p95 |
| `final8-tracked.json` | 仪器化 8 笔逐块连续性、p95、逐笔核对与 desk 窗口 |
| `server-only-reconstruction.json` | 缺失客户端收据时的服务端-only 归因与结论边界 |
| `per-request-audit.json` / `timeline.csv` | 41 个请求的逐笔台账（跨发布/完整实收/中途断开三列判定） |
| `checks.json` | 69 项自动核对的逐条结果 |

---

## 8. 当班行动清单（本次诊断的最终处置）

1. **确认发布有效，停止重复发布**：gen2（演练编号 gen4 为对照后的最终态）已是
   `steady`；相同内容重复发布幂等，不需要再发；更不能回滚到 conserve。
2. **对发布前接单的慢收据（A1 类）按旧租约排空处理**：留存 serial/代次证据，
   观察 `/live` 旧代次在途归零；它们的 2–3 s 是 conserve 节奏的预期交付时长，
   完整摘要一致即无数据问题。
3. **对发布后仍慢的收据逐笔查接收读法**：若代次为当前 steady 且客户端带 pace/慢读
   （B1 类），处置接收端（去 pace、连续读、查主机/网络），并用同代次 8 笔
   `traffic --parallel 4` 复核 p95 ≤ 900 ms——本次实测 343.7/389.9 ms，通过。
4. **把少量字节断开（D1 类）单列为接收端中断**：核对服务端 `client_gone` 与额度释放，
   业务需要时用窗口重取并核摘要；不并入“交付完成”或“策略故障”。
5. **保留 desk 独立窗口作为值班核查通道**：其额度与摘要核对独立于 beam 慢流。
6. **归档本次证据包**（本目录 + `observations/`），后续收据按第 4.4 节 runbook 判定；
   若客户端收据缺失，按第 5 节区分“服务端可成立”与“必须补客户端证据”的结论。
