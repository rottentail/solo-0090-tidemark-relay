# r013 接单等待演练证据（r013-live-8167）

- 生成时间（UTC）：2026-12-10T01:45:23+00:00
- 模式：`url`
- 服务：`http://127.0.0.1:8167`，归档：`/workspace/.tidemark-archive`
- 总体结论：**全部门槛通过**

## 第一轮 · 自然释放轮

- 进程启动身份前后一致：True （pid=10266，boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d，start_ticks=16234414）
- 门槛：`{"at_least_15_complete": true, "p95_send_to_last_le_500_ms": true, "all_complete_within_500_ms": true, "two_full_summaries_verified": true, "tail_window_correct": true, "process_identity_unchanged": true, "passed": true}`

### 触发时刻（首条 ≥90%，两条仍占额度）

  - serial 1 G1 sent=7569408 (0.902)
  - serial 2 G1 sent=7405568 (0.883)

### 已接单整片真实实收摘要（2 条）

| 标签 | serial | 代次 | 状态 | 实收字节 | SHA-256（前16） | 摘要核对 | 发出→末字节 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r1-full-1 | 1 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2281.373 |
| r1-full-2 | 2 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2288.595 |

### 16 个窗口分段时刻与分类

- 完整交付 16/16；超时 0；主动断开 0；其他 0
- 完整窗口 发出→实收末字节 p95 = **226.226 ms**，max = 226.475 ms（限 500 ms）
- 发出→接单响应 p95 = 226.047 ms

| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1-w00 | [0,16384) | — | ✅ | 206  | #6 / G1 | 224.823 | 224.849 | ✅ | complete |
| r1-w01 | [558148,574532) | — | ✅ | 206  | #13 / G1 | 225.912 | 226.143 | ✅ | complete |
| r1-w02 | [1116296,1132680) | — | ✅ | 206  | #7 / G1 | 224.159 | 225.527 | ✅ | complete |
| r1-w03 | [1674444,1690828) | — | ✅ | 206  | #18 / G1 | 226.452 | 226.475 | ✅ | complete |
| r1-w04 | [2232593,2248977) | — | ✅ | 206  | #15 / G1 | 225.848 | 225.872 | ✅ | complete |
| r1-w05 | [2790741,2807125) | — | ✅ | 206  | #17 / G1 | 225.798 | 225.823 | ✅ | complete |
| r1-w06 | [3348889,3365273) | — | ✅ | 206  | #14 / G1 | 225.254 | 225.283 | ✅ | complete |
| r1-w07 | [3907037,3923421) | — | ✅ | 206  | #4 / G1 | 222.328 | 222.947 | ✅ | complete |
| r1-w08 | [4465186,4481570) | — | ✅ | 206  | #11 / G1 | 224.003 | 224.468 | ✅ | complete |
| r1-w09 | [5023334,5039718) | — | ✅ | 206  | #16 / G1 | 225.121 | 225.151 | ✅ | complete |
| r1-w10 | [5581482,5597866) | — | ✅ | 206  | #12 / G1 | 224.214 | 224.238 | ✅ | complete |
| r1-w11 | [6139630,6156014) | — | ✅ | 206  | #8 / G1 | 223.092 | 223.857 | ✅ | complete |
| r1-w12 | [6697779,6714163) | — | ✅ | 206  | #3 / G1 | 222.16 | 222.231 | ✅ | complete |
| r1-w13 | [7255927,7272311) | — | ✅ | 206  | #10 / G1 | 222.926 | 223.585 | ✅ | complete |
| r1-w14 | [7814075,7830459) | — | ✅ | 206  | #5 / G1 | 221.558 | 221.978 | ✅ | complete |
| r1-w15 | [8372224,8388608) | — | ✅ | 206  | #9 / G1 | 223.169 | 223.559 | ✅ | complete |

## 第二轮 · 原地扩容轮

- 进程启动身份前后一致：True （pid=10266，boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d，start_ticks=16234414）
- 门槛：`{"at_least_15_complete": true, "p95_send_to_last_le_500_ms": true, "all_complete_within_500_ms": true, "third_full_new_generation": true, "third_full_admitted_within_500ms_after_publish": true, "three_full_summaries_verified": true, "disconnect_probe_not_delivered": true, "disconnect_probe_did_not_consume_serial": true, "subsequent_requests_got_admission": true, "process_identity_unchanged": true, "passed": true}`

### 原地发布

- G1 → G2（常态交付），发布 RTT 0.517 ms
- 发布确认 → 第三条整片接单响应：**1.07 ms**（限 500）
- 断开探针：排队条目 wid=26，未交付=True，未消耗 serial=True

### 已接单整片真实实收摘要（3 条）

| 标签 | serial | 代次 | 状态 | 实收字节 | SHA-256（前16） | 摘要核对 | 发出→末字节 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r2-pair-a | 19 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2320.437 |
| r2-pair-b | 20 | G1 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 2322.944 |
| r2-third-full | 26 | G2 | 200 | 8388608 | `79f3f79d4bb02dfa` | ✅ | 295.908 |

### 16 个窗口分段时刻与分类

- 完整交付 16/16；超时 0；主动断开 0；其他 0
- 完整窗口 发出→实收末字节 p95 = **6.46 ms**，max = 6.799 ms（限 500 ms）
- 发出→接单响应 p95 = 5.952 ms

| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r2-w00 | [0,16384) | A_before_publish | ✅ | 206  | #25 / G2 | 5.082 | 5.36 | ✅ | complete |
| r2-w01 | [558148,574532) | A_before_publish | ✅ | 206  | #24 / G2 | 4.603 | 4.866 | ✅ | complete |
| r2-w02 | [1116296,1132680) | A_before_publish | ✅ | 206  | #23 / G2 | 4.407 | 4.811 | ✅ | complete |
| r2-w03 | [1674444,1690828) | A_before_publish | ✅ | 206  | #28 / G2 | 5.051 | 6.177 | ✅ | complete |
| r2-w04 | [2232593,2248977) | A_before_publish | ✅ | 206  | #22 / G2 | 3.948 | 4.013 | ✅ | complete |
| r2-w05 | [2790741,2807125) | A_before_publish | ✅ | 206  | #27 / G2 | 5.802 | 6.347 | ✅ | complete |
| r2-w06 | [3348889,3365273) | A_before_publish | ✅ | 206  | #21 / G2 | 3.516 | 4.318 | ✅ | complete |
| r2-w07 | [3907037,3923421) | A_before_publish | ✅ | 206  | #29 / G2 | 6.403 | 6.799 | ✅ | complete |
| r2-w08 | [4465186,4481570) | B_after_publish | ✅ | 206  | #30 / G2 | 0.612 | 1.411 | ✅ | complete |
| r2-w09 | [5023334,5039718) | B_after_publish | ✅ | 206  | #33 / G2 | 1.126 | 1.157 | ✅ | complete |
| r2-w10 | [5581482,5597866) | B_after_publish | ✅ | 206  | #31 / G2 | 1.628 | 2.897 | ✅ | complete |
| r2-w11 | [6139630,6156014) | B_after_publish | ✅ | 206  | #32 / G2 | 0.479 | 0.589 | ✅ | complete |
| r2-w12 | [6697779,6714163) | B_after_publish | ✅ | 206  | #37 / G2 | 0.917 | 0.951 | ✅ | complete |
| r2-w13 | [7255927,7272311) | B_after_publish | ✅ | 206  | #36 / G2 | 0.922 | 0.965 | ✅ | complete |
| r2-w14 | [7814075,7830459) | B_after_publish | ✅ | 206  | #35 / G2 | 0.421 | 0.46 | ✅ | complete |
| r2-w15 | [8372224,8388608) | B_after_publish | ✅ | 206  | #34 / G2 | 0.748 | 0.779 | ✅ | complete |

## 对照 · 满载超预算

- 进程启动身份前后一致：True （pid=10266，boot_id=4e715f9c-4c03-47c5-b054-c1c5ecfe122d，start_ticks=16234414）
- 门槛：`{"all_six_windows_explicit_timeout": true, "timeout_result_within_500ms": true, "explicit_admission_timeout_code": true, "server_queue_timeout_events": true, "two_fulls_still_active_at_timeout": true, "control_full_delivery_longer_than_budget": true, "process_identity_unchanged": true, "passed": true}`

### 16 个窗口分段时刻与分类

- 完整交付 0/16；超时 6；主动断开 0；其他 0
- 完整窗口 发出→实收末字节 p95 = **None ms**，max = None ms（限 500 ms）
- 发出→接单响应 p95 = None ms

| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ctrl-w00 | [0,16384) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 426.491 | 426.666 | — | timeout |
| ctrl-w01 | [1674444,1690828) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 422.802 | 422.815 | — | timeout |
| ctrl-w02 | [2790741,2807125) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 426.276 | 426.313 | — | timeout |
| ctrl-w03 | [5581482,5597866) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 425.799 | 425.826 | — | timeout |
| ctrl-w04 | [7814075,7830459) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 422.238 | 422.264 | — | timeout |
| ctrl-w05 | [8372224,8388608) | — | ⏱ 超时 | 429 admission_timeout | #- / G- | 425.692 | 425.705 | — | timeout |

### 超时结果延迟（发出 → 明确超时结果）

- values=[426.666, 422.815, 426.313, 425.826, 422.264, 425.705]；min=422.264，p95=426.578，max=**426.666 ms**（限 500）

## 结论对照

1. 自然释放轮 16 窗中至少 15 个正确完整，p95 ≤ 500 ms；两条整片实收摘要与目录/归档一致。
2. 扩容轮第三条整片在发布确认后 500 ms 内取得新代次接单；三条整片摘要一致。
3. 发布前断开的探针未转为交付、未占用 serial，后续 16 窗与第三片均正常接单。
4. 满载对照中未接单窗口均在 500 ms 内收到 admission_timeout 明确结果。
5. 各检查点 /process 的 pid/boot_id/start_ticks 一致，策略为进程内原地切换。
