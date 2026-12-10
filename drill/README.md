# 潮痕 · 换班交接演练材料（drill kit）

本目录是 `HANDOVER.md`（仓库根目录的交接手册）的配套演练包，全部只通过
Tidemark Relay 的公开 HTTP 契约工作，**不修改 `relay/` 服务代码**，无第三方依赖。

## 材料清单

| 文件 | 作用 |
| --- | --- |
| `handover_drill.py` | 演练编排器：启动真实服务子进程 + 固定种子样本归档，跑初始告警复现与两组分支，校验全部阈值并写证据 |
| `profiles/protect-total2.json` | 临时配置：在「介质保护」参数（32 KiB 块、8 ms 节奏）基础上把**全局总额度 `slots` 改为 2**，`beam=2`、`desk=2` 各保留 2 |
| `run_drill.sh` | 一键等价于 `python3 drill/handover_drill.py all` |
| `evidence/drill-report.json` | 最近一次完整演练的机器可读证据（时间戳、代次、逐条窗口、两片最终摘要、进程身份、检查项） |
| `evidence/drill-report.md` | 同一轮演练的中文人读报告 |
| `evidence/server-{replay,natural,blocked}.log` | 三个演练服务子进程的启动/异常日志 |
| `evidence/stage-*.json` | 单阶段运行时写出的阶段证据（手动运行 `replay|natural|blocked` 时刷新） |
| `runs/` | 运行期样本归档与工作目录（已 gitignore，可用 `--keep-runs` 保留） |

## 一分钟运行

```sh
python3 -m compileall -q relay          # 仓库自带基线复核
bash drill/run_drill.sh                 # 约 15 秒，退出码 0 表示全部验收通过
```

也可以分阶段运行：

```sh
python3 drill/handover_drill.py replay     # 复现 P1/P2 两阶段双 429 + 两条整片交付
python3 drill/handover_drill.py natural    # 自然恢复组（P2 晚阶段，保持代次 2 / 总额度 2）
python3 drill/handover_drill.py blocked    # 持续受阻组（P1 早阶段，回滚 gen3 + 过期代次 409）
```

对人工启动的常驻服务，还提供值班辅助子命令（手册第 3 节使用）：

```sh
python3 drill/handover_drill.py identity       --url http://127.0.0.1:8167
python3 drill/handover_drill.py apply-temp     --url http://127.0.0.1:8167
python3 drill/handover_drill.py rollback      --url http://127.0.0.1:8167 --expected 2
python3 drill/handover_drill.py phase          --url http://127.0.0.1:8167 --wait p2
python3 drill/handover_drill.py recover-timing --url http://127.0.0.1:8167 --archive .tidemark-archive
python3 drill/handover_drill.py acceptance     --url http://127.0.0.1:8167 \
    --archive .tidemark-archive --expected-generation 2
python3 drill/handover_drill.py probe-window   --url http://127.0.0.1:8167 \
    --key shelf-beacon --channel desk --start 0 --end 16384 \
    --archive .tidemark-archive
```

## 演练如何构造两个样本

系统在保护临时档（`slots=2, beam=2, desk=2`，代次 2）下，两条
`shelf-amulet` 8 MiB beam 整片被两个 beam 租约占满全局 2 个名额；
此后任何新接单（含 desk 16 KiB 窗口）都在接单临界区立即得到 `429 channel_busy`。
租约只在整片发送循环结束（约 2.2–2.4 s，保护节奏 255×8 ms）后释放。

- **自然恢复组 `natural`**：把决策用的首次 desk 429 放在 P2
  （`/live` 中最近一条 beam 的 `sent >= 8 MiB - 4×32 KiB`，距首次释放约 30 ms）。
  重试循环在约 30–40 ms 内拿到第一个正确 desk 窗口（门槛 300 ms，多轮实测
  30.8–37.7 ms），因此**保持已批准总额度 2、不回滚**；随后 20 个 desk 窗口在
  背景 beam 窗口流量下全部正确，p95 通常为个位数毫秒（宿主机抖动时多轮最差约
  24 ms，仍远低于 150 ms）。
- **持续受阻组 `blocked`**：把首次 desk 429 放在 P1（两条整片刚接单，
  `sent≈32 KiB`，距首次释放约 2.3 s）。动手前用 300 ms 探针窗固定「全部 429」
  的决策观测与 `/live`、`/process`、`/deliveries` 证据，再原地回滚
  （代次 2 → 3，内容回到启动常态档 `steady`：slots=8）。第二位值班员持过期
  `expected=2` 再撤回，服务返回 `409 revision_conflict`，当前代次保持 3。
  回滚后 20 个 desk 窗口同样全部正确，p95 为个位数毫秒。

两组的两条原始整片都固定在保护代次 2 上交付完毕（回滚只影响新接单），
客户端实收 8 388 608 字节且 SHA-256 与封存目录一致。

## 验收口径（脚本逐项断言，见 `drill-report.json -> requirement_matrix`）

1. 临时档字段：`slots=2, beam=2, desk=2`，由常态档（启动代次 1）经 `/apply` 发布为代次 2；
   相同内容重复发布返回原代次。
2. Replay：P1、P2 两个时点 beam/desk 各一次 16 KiB 字节入口抽查，均为 429。
3. Natural：首次 desk 429 → 首个正确 16 KiB 窗口 ≤ 300 ms；当前代次始终为 2、总额度始终 2。
4. Blocked：300 ms 观测窗内 desk 探针全 429；实际首次整片收尾距首次 429 远大于 300 ms；
   动手前观测包完整；回滚 200 且代次 +1、策略为常态交付；过期代次撤回 409 且当代次不变。
5. 两组各 20 个连续 desk 16 KiB 窗口（首个正确计入）：HTTP 206、长度 16384、
   区间 SHA-256 与归档文件一致；最近秩 p95 ≤ 150 ms；期间背景 beam 窗口请求持续且字节正确。
6. 两组原两条 8 MiB 整片：HTTP 200、长度、SHA-256、接单代次（=2）、交付簿 `complete` 齐全。
7. 处置前后 `/process` 的 `pid/boot_id/start_ticks` 与 `/proc/<pid>/stat` 独立复核一致
   （同一进程原地变更，未重启）。
