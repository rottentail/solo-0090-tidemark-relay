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

### 跨连接续传凭证

整片交付（省略窗口参数的 200 响应）除 `X-Tide-Stream` 外还返回不可猜测的续传凭证 `X-Tide-Resume-Ticket`（形如 `tmr_…`）。凭证在服务进程内登记，并绑定该次正式交付的封存身份 `(key, size, sha256)` 与原始接单序号；它不绑定策略代次，断线期间原地 `POST /apply` 切换策略不使凭证失效，续传接单仍固定在接单瞬间的当前代次。

接收端保留链路中断前**实际收到**的字节后，用新连接发起凭证续传：

```sh
# offset = 接收端已实收并保留的字节数；prefix 为保留前缀的 SHA-256（可选但强烈建议）
curl -D - -o suffix.bin \
  'http://127.0.0.1:8167/tide/v1/seals/shelf-amulet/bytes?channel=beam&resume=tmr_xxxx&offset=4096&prefix=<前缀sha256>'
```

- 成功续传返回 `206` 与精确 `Content-Range: bytes <offset>-<size-1>/<size>`，响应头回显同一凭证、`X-Tide-Resume-Attempt`、`X-Tide-Resume-Offset` 与 `X-Tide-Resume-Prefix: verified`（服务端独立回读前缀核对摘要）。把保留前缀与本次字节拼接后，长度与 SHA-256 必须等于目录承诺。
- `offset == size` 表示接收端已持有整片：返回 `200`、零字节体与 `X-Tide-Resume-Complete: 1`、`X-Tide-Seal-Sha256` 完成证明。`offset > size` 返回 `416 resume_offset_out_of_range`。
- 凭证不存在或已失效 → `401 resume_ticket_unknown`；凭证绑定的片段与 URL 片段不一致（例如拿 `shelf-amulet` 的凭证复接同长 8 MiB 的 `shelf-beacon`）→ `409 resume_seal_mismatch`；保留前缀摘要与封存前缀不符 → `409 resume_prefix_mismatch`；参数非法 → `400`。错误请求不计入交付完成，凭证可按真实偏移重试。
- 同一凭证可重复提交：每次都是独立连接与独立租约，返回同一后缀；`GET /tide/v1/resumes` 可查看凭证绑定与尝试序列。
- 每个租约在交付簿记录 `archive_read`（该请求自身从归档文件读入的字节数，含前缀核验回读）与 `archive_calls` 口径的累计值在 `/live` 活动快照中同样可见；它是请求级归因，不受同进程 desk 旁路流或采样读取影响。

```sh
python3 -m relay.operator verify resume
```

`verify resume` 在隔离临时归档与真实 HTTP 服务上执行 r002 演练：8 MiB `shelf-amulet` 实收 4 KiB 后以 RST 硬断、原地由 steady 切到 conserve（G1→G2），随后实测精确续接（拼接摘要相符）、偏移到末尾的完成证明、双向同长异片拒绝、重复提交幂等一致与各类错误拒绝后按实际偏移重试；并断言主续传请求的 `archive_read` 相对剩余字节的超出量恰为前缀回读的 4 KiB，不超过 64 KiB 预算且可按 `X-Tide-Stream` 序号单独归因。演练同时保留一条完整完成且摘要不变的 `shelf-beacon` desk 旁路读流，并核对全程 PID/boot_id/start_ticks 同一服务实例。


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

复核通过实际 HTTP 服务与临时归档运行，输出可读的观测数据，结束后释放临时资源。可单独运行 `reads`、`transition`、`medium`、`interruptions` 或 `resume`（跨连接续传专项演练）。自动化测试延期。
