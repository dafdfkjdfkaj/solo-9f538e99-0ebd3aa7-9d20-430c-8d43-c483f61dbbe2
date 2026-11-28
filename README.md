# RTP 返送丢包按时交付测试平台

用真实 UDP 链路验证「RTP 返送（反馈 + 修复）在丢包/延迟后能否按时按序交付」。
FastAPI 提供 `/docs`（Swagger）与浏览器表单页 `/`，故障参数只下发给中间
转发端，发送端与接收端均无故障视角。

除基线试跑 `POST /run` 外，平台提供换源试跑 `POST /run/switch`：更换返送
编码器时监看端沿用原 RTP 会话，验证换机过程中的会话连续性、旧组补发与
按组按序交付。

## 架构

### 基线试跑 `/run`

```
            媒体 (RTP, UDP)                 媒体 (RTP, UDP)
  发送端  ───────────────────►  故障注入转发端  ───────────────────►  接收端
    ▲                                   │                                 │
    │            反馈 (NACK, UDP)       ▼                                 │
    └───────────────────────────────────┴─────────────────────────────────┘
```

- `app/sender.py`：按 20ms 节拍发送两组各四包原包；NACK 模式只在收到反馈时
  重传，RED 模式每组主动发一个 XOR 冗余包。每组额外媒体包（重传或冗余）至多 1 个。
- `app/proxy.py`：**唯一**持有故障表（按原包序号丢弃/加延迟）的组件；转发反馈
  包时加固定单程 20ms，转发修复包（PT=97/98）时加固定单程 20ms，修复包不查故障表。
- `app/receiver.py`：真实检测丢包（收包见空洞立即 NACK；末包丢失由检测定时器
  发现），按组按序交付：包齐即交，到 150ms 截止仍缺则标缺号继续；已交付组不被
  迟到包补写；全部序号运算支持 16 位回绕。
- `app/rtp.py`：RTP（PT=96 原包 / 97 重传 / 98 冗余）与自定义 NACK 编解码。
- `app/runner.py`：编排一次完整测试，以 SSE 流式返回全部事件和结尾统计。

### 换源试跑 `/run/switch`

```
 旧编码器 ──media(各自UDP端口, 旧SSRC)──┐
                                         ├─► 换源转发端 ──media(统一旧SSRC)──► 监看端
 新编码器 ──media(各自UDP端口, 新SSRC)──┘     │  头改写/留存/补发
   ▲ ▲                                         ▼
   │ └──────── NACK(新组,序号重映射) ──────────┤
   └────────────── NACK(旧组) ─────────────────┘
```

- `app/switch_sender.py`：两台独立发送端，各占自己的 UDP 媒体/反馈端口，
  各自配置 SSRC、起始序号、起始时间戳；每 20ms 一包、每组四包，新组紧接
  旧组（旧组末包后一个 20ms 槽位）开播。旧机只在「计划开播 + 应答窗口」
  内应答 NACK，到期即停答（已发出的补包仍可在途到达）；每组最多实发一个补包。
- `app/switch_proxy.py`：
  - **会话连续性（头改写）**：新组包进入后把 SSRC 改为旧机 SSRC，序号/时间戳
    按媒体顺序与原步长接续（16 位序号、32 位时间戳均支持回绕）后再转发；
  - **旧组留存**：旧机原包在故障动作（丢/延迟/转发）**之前**先按字节预算留存
    副本，记录留存峰值；超预算的包不留存；
  - **NACK 路由**：反馈包固定单程 20ms。窗口内旧组 NACK 转旧机；窗口外旧组
    NACK 由转发端用留存的旧机原载荷自答（补回的仍是旧机原内容）；新组 NACK
    重映射到新机本地 SSRC/序号空间后转新机；
  - 补包固定单程 20ms；**每组补包预算在应答 NACK 的时刻即占用**，重复 NACK
    只记 `nack_ignored`，绝不发出第二个补包。
- `app/switch_receiver.py`：只绑定旧机 SSRC 一个 RTP 会话，外来 SSRC 包直接
  拒绝并上报；按组按序，新组即使先收齐也排在旧组交付之后；每组从计划首包起
  150ms 截止，到期仍缺则标缺继续；迟到包只记 `late_packet_ignored`，不回写。
- `app/switch_runner.py`：编排换源试跑，SSE 返回实收 RTP 头、组交付结果、
  补包来源与实发时刻、转发端留存峰值等。

## 交付规则（对应需求）

### 基线试跑

- 连发两组等长 RTP 媒体包，每组 4 包，原包间隔 20ms。
- 修复包、反馈包单程各延迟 20ms（由转发端施加）。
- 每组最多 1 个额外媒体包，重传与冗余共用预算。
- 每组至多丢 1 个原包、其余原包延迟不超过 20ms 时，从本组首包计划发出起
  150ms 内原样交齐（API 校验强制该故障约束）。
- 按组按序：轮到本组且四槽齐全立即交付；截止仍缺则在交付事件中给 `missing_seqs`
  并继续下一组；迟到包只产生 `late_packet_ignored` 事件，绝不回写已交付组。

### 换源试跑

- 两台本地发送端各自绑定 UDP 媒体/反馈端口，SSRC、起始序号、起始时间戳可
  分别设置；均按 20ms 节拍各发一组四包，新组计划首包紧跟旧组末包之后。
- 监看端全程只认旧机 SSRC 一个会话；新组包由转发端改写为旧 SSRC + 接续序号/
  时间戳（沿用原步长，支持 16 位序号与 32 位时间戳回绕）。
- 可对旧组至多丢一个原包（末包丢失即对应基线场景 A 的换机版本），也可对新组
  注入单个故障；请求中填写「新组计划开播后旧机还能补发多久」
  (`old_answer_after_switch_ms`) 与「转发端为补发最多留存多少字节旧组载荷」
  (`proxy_retain_bytes`)。
- 旧机到期即停答；窗口内旧组 NACK 转旧机重传，窗口外由转发端用留存载荷补发，
  补回的只能是旧机原内容；新组 NACK 经序号重映射转新机。每组最多实发一个补包，
  反馈与补包仍各延迟 20ms。
- 各组从计划首包起 150ms，限额内能赶上就交齐；旧组到期仍缺则标缺，新组照常
  收包但排在旧组之后交付。
- 返回：每个实收包的完整 RTP 头（`rtp_header`/`observed_header`）、组交付
  结果（含每槽来源）、补包来源（`old_encoder` / `new_encoder` /
  `proxy_retain_cache`）与实发时刻、转发端留存峰值（`proxy_retention.peak_bytes`）。

## 启动

### docker compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/  或 http://localhost:8000/docs
```

容器内所有测试 UDP 套接字均建立在 loopback 上，仅需发布 8000 HTTP 端口。

### 本地（无容器）

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 运行测试

`POST /run`，请求体示例（起始序号 65533，触发 65535→0 回绕）：

```json
{
  "start_seq": 65533,
  "repair_mode": "nack",
  "faults": [
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": true,  "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": true,  "delay_ms": 0}
  ]
}
```

响应为 `text/event-stream`，事件类型：`run_started`、`packet_sent`、
`original_received`、`nack_sent`、`retx_received`、`fec_received`、
`fec_recovered`、`nack_ignored`、`group_delivered`、`late_packet_ignored`、
`run_finished`（含实发修复包/反馈包统计）、`stream_end`。

`tests/` 内置五个场景：

| 文件 | 场景 |
| --- | --- |
| `scenario_a_last_packet_loss.json` | 两组末包均丢失（回绕），NACK 重传，150ms 内交齐 |
| `scenario_b_timeout_late.json` | 一组预算耗尽后超时标缺，迟到包不补写 |
| `scenario_c_no_fault.json` | 无故障基线，零修复零反馈 |
| `scenario_d_red.json` | XOR 冗余恢复（RED） |
| `scenario_e_delay20.json` | 7 包各延迟 20ms 边界 + 1 丢包重传 |

命令行客户端：

```bash
python3 scripts/run_client.py tests/scenario_a_last_packet_loss.json
```

### 换源试跑 `POST /run/switch`

请求体示例（旧机末包丢失；旧机在新组开播后还能应答 60ms；转发端最多留存
64 字节旧组载荷；端口留 `null` 自动分配，也可固定指定）：

```json
{
  "old_sender": {"ssrc": 12648430, "start_seq": 100, "start_timestamp": 16000},
  "new_sender": {"ssrc": 25263450, "start_seq": 50000, "start_timestamp": 900000},
  "old_group_fault": {"drop_offset": 3, "delay_ms": 0},
  "old_answer_after_switch_ms": 60,
  "proxy_retain_bytes": 64
}
```

可选字段：`new_group_fault`（新组单包故障）、各发送端 `media_port` /
`feedback_port`、`original_interval_ms`、`timestamp_step`、
`feedback_one_way_ms`、`repair_one_way_ms`、`group_deadline_ms`、
`last_packet_detect_ms`，完整定义见 `/docs` 的 `SwitchRequest`。

响应同样为 `text/event-stream`，事件类型：`switch_started`、`packet_sent`、
`proxy_header_rewritten`、`retain_stored`、`retain_removed`、
`retain_budget_exceeded`、`proxy_packet_dropped`、`original_received`、
`retx_received`、`nack_sent`、`nack_routed`、`nack_ignored`、
`nack_unanswerable`、`repair_sent`、`ssrc_mismatch_dropped`、
`group_delivered`、`late_packet_ignored`、`switch_finished`（含两端与转发端
统计、留存峰值）、`stream_end`。

`tests/` 内置九个换源场景：

| 文件 | 场景 |
| --- | --- |
| `switch_a_last_loss_encoder_retx.json` | 旧机末包丢失，应答窗口内旧机重传，150ms 内交齐 |
| `switch_b_last_loss_cache_retx.json` | 窗口为 0，转发端用留存旧载荷补发（峰值 24B） |
| `switch_c_wraparound.json` | 序号 65535→0、时间戳跨 2³² 回绕，接续步长不变 |
| `switch_d_no_fault_retain_cap.json` | 无故障 + 8B 留存限额，超限包不留存 |
| `switch_e_new_group_loss_remap.json` | 新组丢包，NACK 序号重映射后新机重传 |
| `switch_f_window_edge_cache.json` | 窗口仅 5ms，NACK 到达时已过期，缓存补发 |
| `switch_g_gate_and_late.json` | 旧包延迟 400ms，迟到包被忽略且不回写 |
| `switch_h_fixed_ports.json` | 两台发送端使用固定 UDP 端口，可重复试跑 |
| `switch_i_missing_then_gate.json` | 窗口 0 且留存 0，旧组标缺、新组被顺序闸门挡住随后交付 |

命令行客户端：

```bash
python3 scripts/run_switch_client.py tests/switch_a_last_loss_encoder_retx.json
```

## 实测结果摘要（本机 loopback）

### 基线试跑

- 场景 A：两组分别在约 133ms / 212ms（截止 150ms / 230ms，相对各组首包）
  原样交齐；NACK→重传单程往返约 40ms；序号 65535→0 回绕正确。
- 场景 B：缺号组在 230ms 截止标缺 `seq=4` 交付，300ms 延迟原包于约 442ms
  到达被记为 `late_packet_ignored`，已交付内容不补写；第二个 NACK 因每组
  额外包预算耗尽被拒（`nack_ignored_budget=1`）。
- 场景 C/D/E：基线零修复、RED 两组均靠 FEC 恢复、20ms 延迟边界全部按时交齐。
- 同一场景连跑多轮、两个场景并发运行结果一致，无任务/套接字泄漏。

### 换源试跑

- 场景 A：旧机末包在 60ms 被转发端丢弃，监看端 90ms 发 NACK（20ms 到转发端、
  20ms 到旧机），旧机 111ms 重传，补包再经 20ms 于 131ms 到达，旧组 131ms
  （截止 150ms）交齐；新组四包 140ms 收齐，排在旧组之后交付。
- 场景 B/F：旧机窗口已过，转发端用留存的旧机原载荷补发，`repair_sent` 的
  `source=proxy_retain_cache`，旧机实发补包数为 0；场景 B 留存峰值 24 字节。
- 场景 C：旧组序号 65533/65534/65535/0，新组接续为 1/2/3/4；时间戳
  4294967000 起按步长 320 接续并回绕（新组首包时间戳 984），监看端实收头一致。
- 场景 E：新组第二包丢失，NACK（会话序号 105）重映射为新机本地序号 50001，
  新机重传后经头改写回到会话序号 105，新组 161ms（截止 230ms）交齐。
- 场景 G：延迟 400ms 的旧机原包 461ms 才到，记 `late_packet_ignored`，
  已交付内容不补写。
- 场景 I：旧组 150ms 截止标缺 `seq=103`，已先收齐的新组在同一时刻（闸门
  放开后）才交付，顺序严格保持。
- 另经真实 UDP 注入验证：外来 SSRC 包被 `ssrc_mismatch_dropped` 拒绝；
  对同一序号连发三个 NACK 始终只实发一个补包（预算在应答时刻即占用）；
  4 路并发试跑结果一致；固定端口连续三次试跑可正常复用，无套接字泄漏。
