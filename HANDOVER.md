# 潮痕 Tidemark Relay · 换班交接手册（r016 演练版）

> 适用场景：换班时，上一班看到 `beam` 与 `desk` 两个通道同时报繁忙（`429 channel_busy`），
> 正准备撤回刚发布的介质保护配置。接班人必须从**相同的初始告警**出发，在 `beam` 仍有读请求
> 在途的条件下，回答一个问题：
>
> **`desk` 能否从首次 `429` 起 300 ms 内收到第一个正确的 16 KiB 窗口？**
>
> 本手册与 `drill/` 演练包配套，所有命令均在仓库根目录 `/workspace` 下执行，
> 仅使用 Python 3 标准库与仓库既有 HTTP 契约，无需安装依赖。

---

## 0. 一句话结论（先读）

交接时那对结果——**在「整片刚接齐」和「临近首次释放」两个时点，beam/desk 的 16 KiB
抽查都拿到两个 `429`**——本身不足以决定是否撤回。`429` 只说明**接单瞬间**全局/通道额度
已满，而保护档下两条 8 MiB beam 整片的交付节奏约 2.2–2.4 s，租约在整片发完后才释放：

- 若首次 desk `429` 发生在**晚阶段 P2（最近一条 beam 只剩 ≤4 个 32 KiB 块，约 24–32 ms
  后释放）**，重试可在约 30–40 ms 内拿到首个正确窗口 → **能自然恢复，保持已批准的总额度
  `slots=2` 与代次，不撤回**。演练 `natural` 组多轮实测 Δ 为 30.8–37.7 ms（门槛 300 ms；
  最新一轮 `drill/evidence/drill-report.json` 为 36.1 ms）。
- 若首次 desk `429` 发生在**早阶段 P1（两条整片刚接单，`sent≈32 KiB`，距首次释放约
  2.3 s）**，300 ms 观测窗内所有 desk 探针仍是 `429` → **自然恢复必然错过期限**；值班员应
  先保存动手前观测，再**原地回滚**（代次 2→3，回到启动常态档）。演练 `blocked` 组实测
  首次整片收尾距首次 `429` 约 `2.3 s`（最新一轮 2318 ms，早前轮次约 2277 ms）。
- 回滚后，另一位值班员持**过期代次 2** 再撤回，服务必须返回
  `409 revision_conflict`，当前生效代次保持 `3`。
- 两组在处置后各连续验收 **20 个 desk 16 KiB 窗口**（首个正确窗口计入）：全部 HTTP 206、
  字节与封存摘要一致；客户端 p95 多轮运行在约 1–25 ms 之间（含宿主机调度抖动，最差一轮
  自然组 p95=24.4 ms），远低于 `150 ms` 门槛；最新 `all` 轮次自然组 p95=2.96 ms、
  受阻组 p95=2.35 ms。

完整机器证据见 `drill/evidence/drill-report.json`，人读报告见
`drill/evidence/drill-report.md`（每次复跑刷新；耗时随机器负载波动，但 300/150 两道门槛
余量均在 6 倍以上，且所有判定以脚本当场测量值为准）。

---

## 1. 相同的初始告警（事实包）

演练与人工流程都从同一组事实出发，这些事实由固定种子样本归档复现：

| 项 | 值 | 来源 |
| --- | --- | --- |
| 样本归档 | 固定种子生成 18 MiB：`shelf-amulet` 8 MiB（beam 主整片）、`shelf-beacon` 8 MiB（desk 主片段）、`ridge-echo` 2 MiB | `relay/seed.py` |
| 两条在途整片 | 都是 `GET /tide/v1/seals/shelf-amulet/bytes?channel=beam`（整段 8 388 608 B），接单代次 = 保护临时档代次 `2`，接单序号 `X-Tide-Stream` 为 1、2 | `GET /live`、响应头 |
| 临时配置 | `drill/profiles/protect-total2.json`：介质保护参数（`chunk_bytes=32768`、`pause_ms=8`），**全局总额度 `slots=2`**，`beam=2`、`desk=2` | 本仓库演练材料 |
| 启动策略 | 服务默认以 `profiles/steady.json`（常态交付：64 KiB 块、1 ms、`slots=8, beam=6, desk=4`）启动，即**代次 1 = 常态档** | `relay/serve.py` |
| 告警抽查 | 字节入口 `/seals/{key}/bytes?channel=…&start=…&end=…` 的 16 KiB 半开窗口 `[start,end)`；P1、P2 两时点各抽 beam（`shelf-amulet`）与 desk（`shelf-beacon`）一次 | `relay/routes.py` |
| 429 响应体 | `{"error":"channel_busy","detail":"通道当前没有剩余接单额度"}` | `relay/leases.py` |

**为什么 desk 也会一起 429**：接单判定是
`活跃租约数 >= profile.slots`（全局）**或** 该通道租约数 `>= profile.quota(channel)`。
临时档 `slots=2`，而两条 beam 整片正好占满 2 个全局名额；此时即使 `desk=2` 通道额度
空闲，desk 新接单仍被全局额度拦下。`beam` 抽查则同时撞满 beam 通道额度（2/2）与全局额度。

**额度释放时序**：缩减/切换额度只阻止新接单，**在途交付继续**；租约在发送循环结束的
`finally` 中删除。保护档每块 32 KiB、块间睡 8 ms（最后一块后不睡），8 MiB = 256 块，
两条并行整片的服务端交付约 `2.2–2.4 s`。

---

## 2. 演练材料与一键复现（推荐接班人先跑）

```sh
# 0) 仓库自带基线复核（应全部通过）
python3 -m compileall -q relay
python3 -m relay.operator verify all

# 1) 一键演练：replay（初始告警复现）+ natural（自然恢复组）+ blocked（受阻回滚组）
bash drill/run_drill.sh
# 等价于：python3 drill/handover_drill.py all
```

脚本会为每个阶段**启动一个真实的 `python -m relay` 子进程**（临时工作目录、独立回环端口、
`--seed` 自建样本归档），用真实 HTTP 客户端驱动，结束后自动停服并清理归档；全程约 8–20 s，
退出码 `0` 表示 21 项验收对照全部通过。

产物：

- `drill/evidence/drill-report.md` —— 中文报告：时间线、两组 20 窗明细表、两片最终摘要、
  进程身份、验收对照；
- `drill/evidence/drill-report.json` —— 全部原始观测（每次尝试的状态/时标/摘要、
  `/live`、`/process`、`/deliveries`、动手前观测包）；
- `drill/evidence/server-{replay,natural,blocked}.log` —— 三个服务子进程日志；
- 单阶段可单独运行并写 `drill/evidence/stage-<name>.json`：

```sh
python3 drill/handover_drill.py replay     # 复现 P1/P2 两阶段双 429 + 两片完整交付
python3 drill/handover_drill.py natural   # 仅自然恢复组
python3 drill/handover_drill.py blocked    # 仅持续受阻组
```

演练如何构造两个样本（变量只有**首次 desk 429 所处的整片阶段**）：

1. 三组都先以常态档启动（代次 1），`POST /apply` 发布临时档 → 代次 2；
2. 放两条 `shelf-amulet` 8 MiB beam 整片，轮询 `/live` 确认两条 gen-2 beam 租约在途；
3. `replay` 在 P1（刚接单）与 P2（最近一条剩余 ≤4 块）各发 beam+desk 16 KiB 抽查，
   断言四轮全部 429，再等两片交付并核对摘要；
4. `natural` 把决策首次 desk 429 放在 **P2**，随后以 5 ms 退避重试同一 16 KiB 窗口，
   测量「首次 429 响应收齐 → 首个正确窗口收齐」的耗时；**不做任何撤回**，代次保持 2、
   `slots` 保持 2；
5. `blocked` 把决策首次 desk 429 放在 **P1**，先跑 300 ms 探针窗（每 ~40 ms 一次，
   共 7–8 次，应全 429），并把 `/live`、`/process`、`/deliveries`、初始双 429 存入
   `pre_action_observations`；然后才 `POST /rollback {"expected": 2}` → 代次 3（常态档）；
   再用第二个客户端（值班员 B）以 `{"expected": 2}` 重复撤回，断言 `409 revision_conflict`
   且当前代次仍为 3；
6. 两组随后都启动后台 beam 16 KiB 窗口流量（顺序请求、逐窗验摘要），并由主客户端
   连续完成 20 个 desk 窗口（20 ms 核验节奏，429 自动退避重试并逐次留痕），计算
   最近秩 p95（n=20 取第 19 小）。

---

## 3. 接班人人工照做流程（对常驻服务，可与自动演练对照）

下面流程在 `http://127.0.0.1:8167` 上手工走一遍；演练辅助子命令已在本仓库实现，
也可以全部用 `curl`。建议另开两个终端：一个跑服务，一个跑命令。

### 步骤 1 · 启动样本服务并记录「处置前」进程启动身份

```sh
cd /workspace
python3 -m relay --seed --archive .tidemark-archive --host 127.0.0.1 --port 8167
```

看到 `潮痕 http://127.0.0.1:8167` 即就绪（`.tidemark-archive/` 已存在时 `--seed` 不会
重建；该目录在 `.gitignore` 中，是可复现的固定种子样本）。浏览器值班台：
<http://127.0.0.1:8167/>。

另一个终端记录处置前身份（**第 6 节有完整复核方法**）：

```sh
python3 drill/handover_drill.py identity --url http://127.0.0.1:8167 \
  | tee drill/evidence/manual-identity-before.json
```

记下 `pid`、`boot_id`、`start_ticks`（辅助命令同时解析 `/proc/<pid>/stat` 交叉核对）。

### 步骤 2 · 确认当前是常态档代次 1

```sh
curl -s http://127.0.0.1:8167/tide/v1/live | python3 -m json.tool
```

预期：`current.generation = 1`，`current.profile.name = "常态交付"`，`slots = 8`，
`active = []`。

### 步骤 3 · 从常态档发布临时配置（介质保护参数 + 总额度 2 + 两通道各 2）

推荐用辅助命令（自动读取当前代次作为 `expected`，避免代次写错）：

```sh
python3 drill/handover_drill.py apply-temp --url http://127.0.0.1:8167 \
  | tee drill/evidence/manual-apply-temp.json
```

预期 HTTP 200，响应 `generation = 2`，profile 为
`介质保护-总额2临时档`：`chunk_bytes=32768, pause_ms=8, slots=2, beam=2, desk=2`。

等价的纯 curl 写法（全新服务时代次必为 1）：

```sh
curl -s -X POST http://127.0.0.1:8167/tide/v1/apply \
  -H 'Content-Type: application/json' \
  --data-binary @<(python3 -c "import json;print(json.dumps({'expected':1,'profile':json.load(open('drill/profiles/protect-total2.json'))}))") \
  | python3 -m json.tool
```

> 契约：操作必须带当前 `expected` 代次；非法配置 422、过期代次 409，旧状态保持；
> 相同内容重复发布返回原代次（自动演练已断言幂等）。

### 步骤 4 · 放出两条 `shelf-amulet` 8 MiB beam 整片并确认仍在途

```sh
mkdir -p drill/runs/manual
cd drill/runs/manual
for i in 1 2; do
  curl -s -D beam-$i.hdr -o beam-$i.bin \
    'http://127.0.0.1:8167/tide/v1/seals/shelf-amulet/bytes?channel=beam' &
done
cd /workspace
sleep 0.5
curl -s http://127.0.0.1:8167/tide/v1/live | python3 -m json.tool
```

确认 `active` 中恰有两条 `channel=beam, key=shelf-amulet, generation=2` 的租约
（序号 1、2），`sent` 随时间增长。**这就是任务要求确认的「两条 8 MiB beam 整片仍在途」。**

### 步骤 5 · 复现相同的初始告警：字节入口各抽一次 16 KiB 窗口

P1（整片刚接齐，接单后立即抽查；要在两条整片交付的前 ~2 s 内完成）：

```sh
# beam 的 16 KiB 窗口（shelf-amulet，通道 beam）
curl -s -w '\nHTTP %{http_code} 耗时 %{time_total}s\n' \
  'http://127.0.0.1:8167/tide/v1/seals/shelf-amulet/bytes?channel=beam&start=0&end=16384'
# desk 的 16 KiB 窗口（shelf-beacon，通道 desk）
curl -s -w '\nHTTP %{http_code} 耗时 %{time_total}s\n' \
  'http://127.0.0.1:8167/tide/v1/seals/shelf-beacon/bytes?channel=desk&start=0&end=16384'
```

两次都应是 `HTTP 429` + `channel_busy`。也可以用辅助命令（429 时退出码为 2）：

```sh
python3 drill/handover_drill.py probe-window --url http://127.0.0.1:8167 \
  --key shelf-beacon --channel desk --start 0 --end 16384 \
  --archive .tidemark-archive
```

P2（临近首次释放）用阶段辅助命令等待并打印进度判据：

```sh
python3 drill/handover_drill.py phase --url http://127.0.0.1:8167 --wait p2 \
  | tee drill/evidence/manual-phase-p2.json
```

它在最近一条 beam 的 `remaining_32k_blocks <= 4`（名义剩余节奏 ≤ 32 ms）时返回。
**此刻立刻再发一次步骤 5 的两条抽查**，预期仍各为 429（与交接记录的第二个时点一致）。

> 人工用 curl 卡 P1/P2 的精确秒点较难；阶段精确的双样本判定由
> `python3 drill/handover_drill.py all` 自动完成并留证。本步骤用于熟悉入口与响应。

### 步骤 6 · 按阶段做决策（二选一，对应两个演练样本）

#### 分支 A —— 晚阶段 P2：判定可自然恢复，保持总额度 2，不撤回

在步骤 4 的两条整片仍在途时，直接运行 `recover-timing`（命令内部会先轮询 `/live`
等到 P2「最近一条剩余 ≤4 块」再发首次 429，避免手工卡秒点；计时口径与自动演练
`natural` 组一致：t0 取首次 429 响应收齐时刻，t1 取正确窗口收齐时刻，5 ms 退避重试
同一窗口）：

```sh
python3 drill/handover_drill.py recover-timing --url http://127.0.0.1:8167 \
  --archive .tidemark-archive \
  > drill/evidence/manual-recover-timing.json \
  2> drill/evidence/manual-recover-timing.err
echo "退出码=$? （0 表示 Δ≤300ms 且字节正确）"
cat drill/evidence/manual-recover-timing.err
```

想单独查看相位标记可先跑 `python3 drill/handover_drill.py phase --url … --wait p2`。
预期 stderr 文件中打印
`RECOVERY PASS：首个正确窗口距首次 429 约 30–40 ms（门槛 300 ms），字节正确=True`，
JSON 中 `within_300ms=true`、`bytes_correct=true`、`first_correct.generation=2`。
若退出码为 2（JSON 中 `verdict` 为 `wrong_profile` / `no_two_beams` /
`phase_already_passed` / `not_saturated`），按提示补齐前置条件（发布临时档、
重新放两条整片）后重测。

**决策判据**：Δ ≤ 300 ms 即答案为「能等到自然恢复」。此时保持代次 2 与
`slots=2`（已批准的总额度），**不要撤回**；继续观察 `/live` 直到两条整片 `complete`，
然后执行步骤 7 的验收命令并传 `--expected-generation 2`。
（精确的双样本、20 窗与证据归档由 `python3 drill/handover_drill.py natural`
在隔离服务上完整复现。）

#### 分支 B —— 早阶段 P1：判定自然恢复会错过期限，先留观测再原地撤回

若首次 desk 429 发生在 P1（`phase` 快照显示两条 beam 的 `remaining_32k_blocks`
约 250+、名义剩余节奏约 2 s），按以下顺序操作：

1. **动手前固定决策观测**（这些就是值班员作决定的依据，必须先保存）：

```sh
mkdir -p drill/evidence/manual-blocked
curl -s http://127.0.0.1:8167/tide/v1/live       > drill/evidence/manual-blocked/live-before.json
curl -s http://127.0.0.1:8167/tide/v1/process    > drill/evidence/manual-blocked/process-before.json
curl -s http://127.0.0.1:8167/tide/v1/deliveries > drill/evidence/manual-blocked/deliveries-before.json
# 300 ms 决策窗：每 ~40 ms 抽一次 desk 16KiB，记录状态（预期全部 429）
python3 - <<'PY'
import json, time, urllib.request, urllib.error
url='http://127.0.0.1:8167/tide/v1/seals/shelf-beacon/bytes?channel=desk&start={}&end={}'
out=[]; t0=time.monotonic()
while time.monotonic()-t0 < 0.300:
    off=200000+len(out)*16384
    try:
        with urllib.request.urlopen(url.format(off,off+16384), timeout=5) as r:
            r.read(); st=r.status
    except urllib.error.HTTPError as e:
        st=e.code
    out.append({'at_ms': round((time.monotonic()-t0)*1000,1), 'status': st})
    time.sleep(0.04)
print(json.dumps(out, ensure_ascii=False, indent=2))
assert all(p['status']==429 for p in out), '观测窗内出现非 429，重新评估阶段'
open('drill/evidence/manual-blocked/decision-probes-300ms.json','w').write(
    json.dumps(out, ensure_ascii=False, indent=2))
PY
```

2. **值班员 A 原地回滚**（用当前生效代次；步骤 3 后即为 2）：

```sh
python3 drill/handover_drill.py rollback --url http://127.0.0.1:8167 --expected 2 \
  | tee drill/evidence/manual-blocked/rollback-a.json
```

预期 `status=200`，响应 `generation=3`、profile 回到 `常态交付`（`slots=8, beam=6,
desk=4`）。回滚使用的是**上一份生效配置**（代次 1 的常态档），并生成新代次；
两条在途 beam 租约仍固定在代次 2 继续交付，不受影响。

3. **另一位值班员 B 持过期代次再试一次撤回——必须被明确拒绝**：

```sh
python3 drill/handover_drill.py rollback --url http://127.0.0.1:8167 --expected 2 \
  > drill/evidence/manual-blocked/rollback-b-stale.json 2>&1
echo "退出码=$? （期望 3）"
cat drill/evidence/manual-blocked/rollback-b-stale.json
curl -s http://127.0.0.1:8167/tide/v1/live | python3 -c \
  "import sys,json;d=json.load(sys.stdin);print('当前代次',d['current']['generation'],'策略',d['current']['profile']['name'])"
```

预期：HTTP `409`、`error="revision_conflict"`、`detail="当前策略代次已变化"`；
辅助命令在该响应下以退出码 `3` 结束并在 stderr 打印「已明确拒绝」；
`/live` 显示当前代次**仍为 3**。变更簿 `changes` 只有 `1→2 apply` 与
`2→3 rollback` 两条，被拒绝的请求不产生变更事件。

> 自动演练的 `blocked` 组把以上全部断言（含观测包完整性、实际释放远超 300 ms）
> 固化在 `drill/evidence/drill-report.json` 中。

### 步骤 7 · 处置后 20 个 desk 16 KiB 窗口连续验收（两组同一口径）

在服务仍有 beam 读请求（步骤 4 的两条整片或背景 beam 窗口流量）时执行：

```sh
# 分支 A（保持代次 2）：
python3 drill/handover_drill.py acceptance --url http://127.0.0.1:8167 \
  --archive .tidemark-archive --expected-generation 2 \
  > drill/evidence/manual-acceptance-natural.json 2> drill/evidence/manual-acceptance-natural.err
# 分支 B（已回滚到代次 3）：
python3 drill/handover_drill.py acceptance --url http://127.0.0.1:8167 \
  --archive .tidemark-archive --expected-generation 3 \
  > drill/evidence/manual-acceptance-blocked.json 2> drill/evidence/manual-acceptance-blocked.err
```

该命令：启动后台 beam 16 KiB 窗口流量（约 0.5 s 内 80–100 次请求并逐窗验摘要），
然后连续请求 20 个 desk 窗口 `[0,16KiB) … [311296,327680)`（首个正确窗口即第 1 个；
遇到 429 自动 5 ms 退避、最多 10 次并记录每次尝试），用归档文件独立计算区间
SHA-256 核对字节，输出每个窗口的端到端客户端耗时与 p95。

- **通过标准（与自动演练一致）**：

- `n = 20`，每个窗口最终 `status = 206`、`length = 16384`、`bytes_correct = true`；
- `p95_nearest_rank_ms ≤ 150`（多轮自动演练实测 p95 约 1–25 ms；人工常驻服务实测约
  1.4 ms；具体以当次 JSON 为准）；
- `generation_matches_expected = true`（A=2，B=3）；
- stderr 打印 `ACCEPTANCE PASS`，进程退出码 0。

### 步骤 8 · 复核处置后进程启动身份（必须与步骤 1 同一进程）

```sh
python3 drill/handover_drill.py identity --url http://127.0.0.1:8167 \
  | tee drill/evidence/manual-identity-after.json
PID=$(curl -s http://127.0.0.1:8167/tide/v1/process | python3 -c "import sys,json;print(json.load(sys.stdin)['pid'])")
ps -o pid,ppid,user,lstart,etime,cmd -p "$PID"
cat /proc/sys/kernel/random/boot_id
```

通过判据见第 6 节。策略发布/回滚都是**进程内状态变更**，不应出现新 PID、
`start_ticks` 变化或重启后的启动时刻。

### 步骤 9 · 复核原先接单的两条整片是否完整交付

```sh
cd drill/runs/manual
for i in 1 2; do
  echo "== beam-$i =="
  stat -c '字节数=%s' beam-$i.bin
  sha256sum beam-$i.bin
  grep -i -E 'HTTP/|X-Tide-Generation|X-Tide-Stream|Content-Length' beam-$i.hdr
done
curl -s http://127.0.0.1:8167/tide/v1/seals/shelf-amulet \
  | python3 -c "import sys,json;d=json.load(sys.stdin);print('目录声明 size=',d['size'],'sha256=',d['sha256'])"
curl -s http://127.0.0.1:8167/tide/v1/deliveries | python3 -m json.tool
```

通过判据见第 7 节。演练中两条整片的固定摘要为
`79f3f79d4bb02dfa1bffdeeacc9ca516753573d31e39bc1d79178f07df43565f`
（`shelf-amulet`，固定种子；每次重建归档都相同），响应头代次均为 `2`
（回滚不改变已接纳租约的代次），交付簿中对应序号结局为 `complete`。

### 步骤 10 · 收尾

```sh
# 停掉人工服务（在运行服务的终端 Ctrl-C，或）
kill "$PID"
# 自动演练的隔离服务由脚本自行清理；drill/runs/ 为 gitignore 的运行目录
```

把第 6–9 步保存的证据与第 5 节记录表归档到交接记录。

---

## 4. 阶段判定规则（接班人的决策表）

`tide/v1/live` 的每条活动 beam 租约带 `sent`（服务端已写入套接字的字节，
每 32 KiB 递增）。对最近一条 beam 计算：

```
k = ceil((8388608 - sent) / 32768)          # 剩余 32KiB 块数
释放余量 ≈ k × 8 ms                           # 保护档块间节奏（含当前块后的睡眠）
```

| 告警阶段 | /live 进度信号 | 到首次释放 | 300 ms 内首个正确 desk 窗口？ | 处置 | 采用代次 |
| --- | --- | --- | --- | --- | --- |
| P1 整片刚接齐 | 两条 beam `sent≈32768`，`k≈255` | ≈ 2.0–2.4 s | **否**（300 ms 探针全 429） | 先存观测，再原地回滚 | 2 → **3**（常态档） |
| P2 临近首次释放 | 最近一条 `k≤4`（本演练阈值） | ≈ 24–40 ms | **是**（重试约 30–40 ms 成功） | 保持总额度 2，继续观察 | **2**（不变） |

边界处理：若 `k` 在 5–30 之间（名义余量约 40–240 ms），用 5 ms 间隔重试并以
实测 Δ 为准——**判据是实测的「首次 429 → 首个正确窗口」墙钟时间，不是估算**；
估算只用于决定是否值得等。任何一次重试拿到 206 且字节摘要正确，即自然恢复成立。

注意：`/process` 的 `io.rchar` 是全进程累计读计数（包含核验、采样本身），
比较前后差值需在相同采样条件下进行；它用于工作量旁证，不用于判定窗口正确性。

---

## 5. 验收记录模板（接班人填写并随交接归档）

对**每一组**（自然恢复 / 持续受阻）记录：

| 记录项 | 自然恢复组 | 持续受阻组 |
| --- | --- | --- |
| 初始告警阶段（P1/P2） |  |  |
| 首次 desk `429` 时刻（墙钟 + monotonic_ns） |  |  |
| 首个正确 16 KiB 窗口时刻 |  |  |
| 首次 429 → 首个正确窗口 Δ(ms)，是否 ≤300 |  |  |
| 采用的策略代次 / 策略名 / slots |  |  |
| 回滚请求与响应（代次变化） | 不回滚 |  |
| 过期代次撤回的 HTTP 状态与 error | — | 期望 409 `revision_conflict` |
| 过期拒绝后当前代次 |  | 期望不变 |
| 20 窗口全部 206 且字节正确 |  |  |
| 20 窗客户端 p95(ms) / max(ms)，是否 ≤150 |  |  |
| 同期 beam 窗口请求数 / 正确数 |  |  |
| 原 beam-1：序号/HTTP/字节/SHA 匹配/代次/交付簿结局 |  |  |
| 原 beam-2：序号/HTTP/字节/SHA 匹配/代次/交付簿结局 |  |  |
| 处置前 pid/boot_id/start_ticks |  |  |
| 处置后 pid/boot_id/start_ticks（是否一致） |  |  |

自动演练的等价记录已由 `drill/evidence/drill-report.json` 给出，字段路径：

- 首个成功时刻：`stages.natural.first_success.at_wall`、
  `...from_first_desk_429_ms`；受阻组见 `stages.blocked.first_success` 与
  `rollback_action`、`expired_generation_rollback_retry`；
- 策略代次：`stages.*.protect_generation`（=2）、
  `stages.blocked.rollback_action.response.generation`（=3）；
- 两片最终实收摘要：`stages.*.original_beams_final[*].receipt`
  （`serial/status/length/sha256/elapsed_ms`）与 `sha_matches_catalog`、
  `delivery_book_entries[*].result`；
- 20 窗明细与 p95：`stages.*.streak.windows[*]`、
  `streak.p95_nearest_rank_ms`；
- 进程身份：`stages.*.process_before/after` 与 `proc_stat_before/after`、
  `identity_same_before_after`。

---

## 6. 进程启动身份复核（处置前后必须做）

策略发布与回滚设计为**同一 Python 进程内**状态切换（`Relay.control` 下的
`Coordinator` 锁 + `Revisions`），进程重启才会改用启动时 `--profile` 选定的文件。
因此复核目标是证明「处置没有重启服务」：

1. **服务自报**（`GET /process`，Linux 可用）：`pid`、`boot_id`
   （`/proc/sys/kernel/random/boot_id`，同一机器同一次启动内不变）、
   `start_ticks`（`/proc/self/stat` 第 22 字段，单位 clock ticks）、`threads`、
   `rss_bytes`、`status="available"`。
2. **外部独立复核**：`python3 drill/handover_drill.py identity --url …` 会额外解析
   `/proc/<pid>/stat` 的 `start_ticks`；也可手动：

   ```sh
   PID=$(curl -s http://127.0.0.1:8167/tide/v1/process | python3 -c "import sys,json;print(json.load(sys.stdin)['pid'])")
   ps -o pid,ppid,lstart,cmd -p "$PID"          # 人类可读启动时刻与命令行
   python3 - <<PY
   from pathlib import Path
   raw = Path('/proc/$PID/stat').read_text()
   f = raw.rsplit(')',1)[1].split()
   print('start_ticks =', f[19], 'threads =', f[17])
   PY
   ```

3. **通过判据**：处置前后 `(pid, boot_id, start_ticks)` 三元组完全相同，
   `/proc` 独立解析的 `start_ticks` 前后相同，`ps` 的 `START` 时间不变。
   自动演练对三个阶段都断言了这一点（报告中 `identity_same_before_after: true`）。
   若字段显示 `status="unsupported"/"unavailable"`（非 Linux 或 procfs 不可读），
   以 `ps`/容器编排的进程启动记录为准，并在交接中注明观测降级。

---

## 7. 原先接单的两片整片交付复核（必须逐片完成）

「服务端已交给套接字的字节」不等于「对端已接收」（PROJECT_SPEC 业务模型明确）。
因此必须用**客户端落盘的完整字节**做身份核对：

1. 两个后台 curl 各自保存响应头（`-D beam-$i.hdr`）与正文（`-o beam-$i.bin`）；
2. 每片正文必须 `stat` 大小 = `8388608`（与 `GET /seals/shelf-amulet` 的 `size` 一致）；
3. `sha256sum beam-$i.bin` 必须等于目录摘要
   `79f3f79d4bb02dfa1bffdeeacc9ca516753573d31e39bc1d79178f07df43565f`
   （自动演练中由 `Probe` 边收边算摘要，结论相同）；
4. 响应头必须有 `HTTP/1.1 200 OK`、`Content-Length: 8388608`、
   `X-Tide-Generation: 2`（接单瞬间固定的代次；**即使中途回滚到代次 3，这两片仍记 2**）、
   `X-Tide-Stream: 1` 与 `2`；
5. `GET /deliveries` 的 `recent` 中对应序号记录 `result="complete"`、
   `sent=8388608`，`totals.complete` 增加；中断的流会记 `client_gone` 且
   `sent < expected`，不算完整交付。

自动演练的 `original_beams_final` 与 `delivery_book_entries` 已逐片给出上述证据；
`relay.operator verify transition` 也覆盖「切换时代次固定、旧流完整、同进程」契约。

---

## 8. 浏览器值班台（可选的人工观测面）

打开 <http://127.0.0.1:8167/>：

- 顶部 gauge：服务进程 PID、在途读流数与额度上限、当前策略名与代次、进程累计
  `rchar`、RSS/线程；
- 左栏「封存片段」可对 `shelf-amulet` / `shelf-beacon` 做同步摘要核验
  （`POST /seals/{key}/inspect`）；「运行记录」可切换在途表与交付簿；
- 右栏策略表单可载入/填写策略字段并「应用策略」（需与页面显示的当前代次匹配），
  「回滚」按钮按当前代次调用 `/rollback`；「最近变更」列出代次切换。

浏览器面板与 JSON 入口同源同契约；**验收数字以命令行客户端测量与
`drill/evidence/` 证据为准**（浏览器不提供 p95 与区间摘要核对）。

---

## 9. 故障排查与注意事项

- **端口 8167 被占用**：换 `--port 8168` 启动，并给所有辅助命令加
  `--url http://127.0.0.1:8168`；自动演练始终使用临时端口，不受影响。
- **想重建样本归档**：`rm -rf .tidemark-archive` 后重新带 `--seed` 启动即可
  （固定种子，字节与摘要不变）。这是演练样本目录，切勿对真实封存归档执行删除/改写；
  `relay.operator verify medium` 只会在隔离临时副本上改字节。
- **演练中途失败**：脚本对基础设施问题会直接报错并保留 `drill/evidence/server-*.log`；
  验收断言失败会以退出码 1 结束并在控制台列出未通过项。机器高负载只会增大毫秒级
  延迟，150 ms / 300 ms 门槛余量充足；如偶发调度抖动，直接重跑 `bash drill/run_drill.sh`。
- **不要在归档目录内运行解释器**：演练脚本位于 `drill/`，归档由服务子进程在
  `drill/runs/` 或 `.tidemark-archive/` 中读写；脚本通过 `REPO_ROOT` 导入仓库
  `relay` 包，服务子进程以仓库根为 cwd。
- **Python 版本**：开发环境为 Python 3.11，项目目标 3.12；代码仅用标准库，
  3.11/3.12 均可运行。
- **429 不是介质故障**：它是接单临界区的容量拒绝，不计入在途；被拒请求不产生租约、
  不影响已有整片。看到 429 先看 `/live` 的阶段与 `sent`，再决定等待还是回滚，
  不要凭单轮抽查直接撤回。
- **代次纪律**：所有 `--expected` 必须等于 `/live.current.generation`；
  撤回成功后旧代次立即失效，重复提交必然 `409 revision_conflict`，且不会改变当前配置。
- **提交物**：本手册、`drill/` 脚本与配置、`drill/evidence/` 证据均应留在任务分支；
  `drill/runs/` 与 `__pycache__/` 已被 `drill/.gitignore` 忽略。

---

## 附录 A · 任务要求 → 仓库证据对照

| 任务要求 | 落地物 / 证据 |
| --- | --- |
| 留下可照做的交接手册 | 本文件 `HANDOVER.md`（第 3 节逐步命令、第 4 节决策表、第 5 节记录模板） |
| 留下演练材料 | `drill/handover_drill.py`、`drill/run_drill.sh`、`drill/README.md`、`drill/profiles/protect-total2.json` |
| 用样本归档从常态档发布临时配置，介质保护总额度改 2、两通道各 2 | `protect-total2.json`（slots=2, beam=2, desk=2，其余同 conserve）；报告 `temp_apply`（gen1→2） |
| 确认两条 `shelf-amulet` 8 MiB beam 整片在途 | 报告 `original_beams_setup` / `beams_in_transit_confirmed`（两条 gen-2 beam 租约） |
| 两时点字节入口各抽 beam/desk 16 KiB，均得两个 429 | replay `alert_p1_just_accepted`、`alert_p2_near_release`；矩阵 `p1/p2_two_429` |
| 从相同初始告警判断 300 ms 内首个正确窗口 | natural `first_success.from_first_desk_429_ms`（最新轮 36.1 ms，多轮 30.8–37.7 ms，≤300）；manual `recover-timing` 分支 A 流程 |
| 按告警发生阶段构造自然恢复组与受阻组 | `stage_group('natural')`（P2）与 `stage_group('blocked')`（P1），同一脚本可复跑 |
| 自然恢复组保持已批准总额度 2 | natural `policy_retained_generation=true`，终态 gen2/slots2 |
| 受阻组原地撤回并保留动手前观测 | blocked `rollback_action`（200 gen3 常态档）+ `pre_action_observations`（live/process/deliveries/探针） |
| 另一值班员按过期代次再撤回须拒绝且当代次一致 | blocked `expired_generation_rollback_retry`：409 `revision_conflict`，`current_generation_after=3` |
| 两组各连续 20 个 desk 16 KiB（首个计入）全对、p95≤150 | `streak.windows`（20 条明细）、`p95_nearest_rank_ms`；矩阵两项 |
| 继续有 beam 窗口请求 | `beam_window_load`（每轮约 70–100 次顺序 16 KiB beam 请求，逐窗验摘要；偶发 429 也如实计数） |
| 记录首个成功时刻、策略代次、两片最终实收摘要 | 报告 `first_success`、`protect_generation`/`rollback_action`、`original_beams_final` + 第 5 节模板 |
| 复核处置前后进程启动身份 | 第 6 节；每阶段 `process_before/after`、`proc_stat_*`、`identity_same_before_after` |
| 复核原先接单整片完整交付 | 第 7 节；`original_beams_final`（200/8388608/SHA 匹配/gen2）与交付簿 `complete` |
| 不破坏项目既有工作流复核 | `python3 -m relay.operator verify all` 全部通过；未修改 `relay/` 服务代码 |

## 附录 B · HTTP 契约速查（前缀 `/tide/v1`）

| 方法与入口 | 说明 |
| --- | --- |
| `GET /seals` / `GET /seals/{key}` | 目录与单片段身份（size、sha256、潮次）；未知 404 |
| `GET /seals/{key}/bytes?channel=beam\|desk&start=&end=` | 窗口半开区间；小窗 206 + `Content-Range`；省略区间读整片 200；非法区间 416；饱和 429；长度漂移 409 |
| `POST /seals/{key}/inspect` | 同步摘要核验（match/mismatch/changed_during_read，缺失 409） |
| `GET /live` | 当前代次策略、变更簿（近 24）、活动租约（序号/通道/代次/`sent`） |
| `GET /deliveries` | 最近 256 次完成记录与累计分类（含 `channel_busy` 拒绝计数） |
| `GET /process` | PID、boot_id、start_ticks、线程、RSS、全进程 I/O（非 Linux 显式 unavailable） |
| `POST /apply` | body `{"expected":<当前代次>,"profile":{...}}`；非法 422、过期 409；同内容幂等返回原代次 |
| `POST /rollback` | body `{"expected":<当前代次>}`；回到上一份生效配置并生成新代次；无前身 409 `no_predecessor`、代次过期 409 `revision_conflict` |

响应头 `X-Tide-Stream` = 接单序号，`X-Tide-Generation` = 接纳瞬间固定的策略代次，
`ETag` = 封存 SHA-256。
