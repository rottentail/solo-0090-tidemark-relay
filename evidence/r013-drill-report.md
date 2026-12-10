# r013 接单等待演练证据（r013-self）

- 生成时间（UTC）：2026-12-10T01:45:12+00:00
- 模式：`self`
- 服务：`http://127.0.0.1:34927`，归档：`/workspace/evidence/runs/r013-self-20261210-014512/archive`
- 总体结论：**全部门槛通过**

## 第一轮 · 自然释放轮

- 进程启动身份前后一致：True （pid=9817，boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d，start_ticks=16233321）
- 门槛：`{"at_least_15_complete": true, "p95_send_to_last_le_500_ms": true, "all_complete_within_500_ms": true, "two_full_summaries_verified": true, "tail_window_correct": true, "process_identity_unchanged": true, "passed": true}`

### 触发时刻（首条 ≥90%，两条仍占额度）

  - serial 1 G1 sent=7569408 (0.902)
  - serial 2 G1 sent=7471104 (0.891)

### 已接单整片真实实收摘要（2 条）

| 标签 | serial | 代次 | 状态 | 实收字节 | SHA-256（前16） | 摘要核对 | 发出→末字节 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r1-full-1 | 1 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2334.954 |
| r1-full-2 | 2 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2321.964 |

### 16 个窗口分段时刻与分类

- 完整交付 16/16；超时 0；主动断开 0；其他 0
- 完整窗口 发出→实收末字节 p95 = **227.507 ms**，max = 229.906 ms（限 500 ms）
- 发出→接单响应 p95 = 227.43 ms

| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1-w00 | [0,16384) | — | ✅ | 206  | #14 / G1 | 229.763 | 229.906 | ✅ | complete |
| r1-w01 | [558148,574532) | — | ✅ | 206  | #7 / G1 | 226.181 | 226.226 | ✅ | complete |
| r1-w02 | [1116296,1132680) | — | ✅ | 206  | #9 / G1 | 224.941 | 224.995 | ✅ | complete |
| r1-w03 | [1674444,1690828) | — | ✅ | 206  | #11 / G1 | 225.452 | 225.475 | ✅ | complete |
| r1-w04 | [2232593,2248977) | — | ✅ | 206  | #4 / G1 | 221.171 | 221.778 | ✅ | complete |
| r1-w05 | [2790741,2807125) | — | ✅ | 206  | #13 / G1 | 226.653 | 226.707 | ✅ | complete |
| r1-w06 | [3348889,3365273) | — | ✅ | 206  | #12 / G1 | 224.024 | 224.694 | ✅ | complete |
| r1-w07 | [3907037,3923421) | — | ✅ | 206  | #16 / G1 | 224.592 | 224.618 | ✅ | complete |
| r1-w08 | [4465186,4481570) | — | ✅ | 206  | #6 / G1 | 221.154 | 222.424 | ✅ | complete |
| r1-w09 | [5023334,5039718) | — | ✅ | 206  | #10 / G1 | 222.774 | 223.112 | ✅ | complete |
| r1-w10 | [5581482,5597866) | — | ✅ | 206  | #5 / G1 | 220.109 | 221.172 | ✅ | complete |
| r1-w11 | [6139630,6156014) | — | ✅ | 206  | #17 / G1 | 222.404 | 222.518 | ✅ | complete |
| r1-w12 | [6697779,6714163) | — | ✅ | 206  | #8 / G1 | 221.118 | 221.161 | ✅ | complete |
| r1-w13 | [7255927,7272311) | — | ✅ | 206  | #3 / G1 | 216.92 | 217.294 | ✅ | complete |
| r1-w14 | [7814075,7830459) | — | ✅ | 206  | #18 / G1 | 221.638 | 221.662 | ✅ | complete |
| r1-w15 | [8372224,8388608) | — | ✅ | 206  | #15 / G1 | 221.478 | 221.516 | ✅ | complete |

## 第二轮 · 原地扩容轮

- 进程启动身份前后一致：True （pid=9817，boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d，start_ticks=16233321）
- 门槛：`{"at_least_15_complete": true, "p95_send_to_last_le_500_ms": true, "all_complete_within_500_ms": true, "third_full_new_generation": true, "third_full_admitted_within_500ms_after_publish": true, "three_full_summaries_verified": true, "disconnect_probe_not_delivered": true, "disconnect_probe_did_not_consume_serial": true, "subsequent_requests_got_admission": true, "process_identity_unchanged": true, "passed": true}`

### 原地发布

- G1 → G2（常态交付），发布 RTT 1.284 ms
- 发布确认 → 第三条整片接单响应：**1.228 ms**（限 500）
- 断开探针：排队条目 wid=26，未交付=True，未消耗 serial=True

### 已接单整片真实实收摘要（3 条）

| 标签 | serial | 代次 | 状态 | 实收字节 | SHA-256（前16） | 摘要核对 | 发出→末字节 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r2-pair-a | 19 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2267.127 |
| r2-pair-b | 20 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2240.931 |
| r2-third-full | 23 | G2 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 364.722 |

### 16 个窗口分段时刻与分类

- 完整交付 16/16；超时 0；主动断开 0；其他 0
- 完整窗口 发出→实收末字节 p95 = **17.553 ms**，max = 17.828 ms（限 500 ms）
- 发出→接单响应 p95 = 17.323 ms

| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r2-w00 | [0,16384) | A_before_publish | ✅ | 206  | #33 / G2 | 17.545 | 17.828 | ✅ | complete |
| r2-w01 | [558148,574532) | A_before_publish | ✅ | 206  | #25 / G2 | 16.582 | 16.613 | ✅ | complete |
| r2-w02 | [1116296,1132680) | A_before_publish | ✅ | 206  | #28 / G2 | 17.249 | 17.462 | ✅ | complete |
| r2-w03 | [1674444,1690828) | A_before_publish | ✅ | 206  | #27 / G2 | 15.451 | 15.482 | ✅ | complete |
| r2-w04 | [2232593,2248977) | A_before_publish | ✅ | 206  | #29 / G2 | 16.624 | 16.744 | ✅ | complete |
| r2-w05 | [2790741,2807125) | A_before_publish | ✅ | 206  | #21 / G2 | 11.628 | 12.094 | ✅ | complete |
| r2-w06 | [3348889,3365273) | A_before_publish | ✅ | 206  | #24 / G2 | 11.571 | 12.474 | ✅ | complete |
| r2-w07 | [3907037,3923421) | A_before_publish | ✅ | 206  | #22 / G2 | 10.609 | 11.283 | ✅ | complete |
| r2-w08 | [4465186,4481570) | B_after_publish | ✅ | 206  | #26 / G2 | 3.355 | 3.717 | ✅ | complete |
| r2-w09 | [5023334,5039718) | B_after_publish | ✅ | 206  | #31 / G2 | 4.954 | 4.981 | ✅ | complete |
| r2-w10 | [5581482,5597866) | B_after_publish | ✅ | 206  | #36 / G2 | 4.452 | 5.103 | ✅ | complete |
| r2-w11 | [6139630,6156014) | B_after_publish | ✅ | 206  | #30 / G2 | 2.744 | 2.838 | ✅ | complete |
| r2-w12 | [6697779,6714163) | B_after_publish | ✅ | 206  | #32 / G2 | 3.145 | 3.169 | ✅ | complete |
| r2-w13 | [7255927,7272311) | B_after_publish | ✅ | 206  | #34 / G2 | 3.044 | 3.068 | ✅ | complete |
| r2-w14 | [7814075,7830459) | B_after_publish | ✅ | 206  | #35 / G2 | 3.585 | 3.722 | ✅ | complete |
| r2-w15 | [8372224,8388608) | B_after_publish | ✅ | 206  | #37 / G2 | 3.293 | 3.327 | ✅ | complete |

## 对照 · 满载超预算

- 进程启动身份前后一致：True （pid=9817，boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d，start_ticks=16233321）
- 门槛：`{"all_six_windows_explicit_timeout": true, "timeout_result_within_500ms": true, "explicit_admission_timeout_code": true, "server_queue_timeout_events": true, "two_fulls_still_active_at_timeout": true, "control_full_delivery_longer_than_budget": true, "process_identity_unchanged": true, "passed": true}`

### 16 个窗口分段时刻与分类

- 完整交付 0/16；超时 6；主动断开 0；其他 0
- 完整窗口 发出→实收末字节 p95 = **None ms**，max = None ms（限 500 ms）
- 发出→接单响应 p95 = None ms

| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ctrl-w00 | [0,16384) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 424.667 | 424.678 | — | timeout |
| ctrl-w01 | [1674444,1690828) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 424.525 | 424.539 | — | timeout |
| ctrl-w02 | [2790741,2807125) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 426.52 | 426.538 | — | timeout |
| ctrl-w03 | [5581482,5597866) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 423.379 | 423.399 | — | timeout |
| ctrl-w04 | [7814075,7830459) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 424.328 | 424.352 | — | timeout |
| ctrl-w05 | [8372224,8388608) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 424.591 | 424.61 | — | timeout |

### 超时结果延迟（发出 → 明确超时结果）

- values=[424.678, 424.539, 426.538, 423.399, 424.352, 424.61]；min=423.399，p95=426.073，max=**426.538 ms**（限 500）

## 结论对照

1. 自然释放轮 16 窗中至少 15 个正确完整，p95 ≤ 500 ms；两条整片实收摘要与目录/归档一致。
2. 扩容轮第三条整片在发布确认后 500 ms 内取得新代次接单；三条整片摘要一致。
3. 发布前断开的探针未转为交付、未占用 serial，后续 16 窗与第三片均正常接单。
4. 满载对照中未接单窗口均在 500 ms 内收到 admission_timeout 明确结果。
5. 各检查点 /process 的 pid/boot_id/start_ticks 一致，策略为进程内原地切换。
