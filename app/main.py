"""FastAPI entry point.

Endpoints
---------
* ``GET  /``             minimal browser forms to build and run a scenario;
* ``GET  /docs``         Swagger UI (auto-generated);
* ``POST /run``          baseline scenario, returns Server-Sent Events with
                         per-packet / per-group events and a final summary;
* ``POST /run/switch``   encoder-switch trial: two local senders on their own
                         UDP ports, one continuous RTP session at the
                         receiver, post-switch old-group retransmission;
* ``GET  /health``       liveness probe.
"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse

from .config import TestRequest
from .runner import run_stream
from .switch_config import SwitchRequest
from .switch_runner import run_switch_stream

app = FastAPI(
    title="RTP 返送丢包按时交付测试平台",
    version="1.1.0",
    description=(
        "真实 UDP 链路：发送端 -> 故障注入转发端 -> 接收端。"
        "两组各四包，支持 NACK 重传或 XOR 冗余，按组按序、150ms 截止交付，"
        "事件以 SSE 流式返回。`/run/switch` 为换源试跑：两台本地发送端"
        "（各自 UDP 端口/SSRC/序号/时间戳），监看端沿用旧机 RTP 会话，"
        "转发端改写新组包头并可在旧机停答后用留存载荷补发旧组。"
    ),
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/run")
async def run(req: TestRequest) -> StreamingResponse:
    return StreamingResponse(
        run_stream(req),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post(
    "/run/switch",
    responses={
        200: {
            "content": {"text/event-stream": {}},
            "description": "换源试跑事件流：实收 RTP 头、组交付结果、"
            "补包来源与实发时刻、转发端留存峰值等。",
        }
    },
)
async def run_switch(req: SwitchRequest) -> StreamingResponse:
    return StreamingResponse(
        run_switch_stream(req),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


_FORM_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>RTP 返送丢包按时交付测试</title>
<style>
body { font-family: ui-monospace, Menlo, Consolas, monospace; margin: 2rem; }
table { border-collapse: collapse; margin: 1rem 0; }
th, td { border: 1px solid #888; padding: 4px 10px; text-align: center; }
input[type=number] { width: 7em; }
#out { white-space: pre-wrap; background: #111; color: #9f9; padding: 1rem;
       border-radius: 8px; max-height: 60vh; overflow: auto; font-size: 12px; }
button { padding: 6px 18px; }
.tabs button { padding: 8px 22px; margin-right: 8px; cursor: pointer; }
.tabpane { display: none; }
.tabpane.active { display: block; }
textarea { width: 100%; max-width: 760px; height: 22em; font-family: inherit;
           font-size: 12px; }
</style>
</head>
<body>
<div class="tabs">
  <button onclick="showTab(0)" id="tabbtn0">基线试跑 /run</button>
  <button onclick="showTab(1)" id="tabbtn1">换源试跑 /run/switch</button>
</div>

<div class="tabpane active" id="pane0">
<h2>RTP 返送丢包按时交付测试</h2>
<p>起始序号（65533 可触发 16 位回绕）：
  <input id="start_seq" type="number" min="0" max="65535" value="65533">
  修复方式：
  <select id="repair_mode"><option value="nack">nack 重传</option><option value="red">red 冗余</option></select>
</p>
<table id="faults">
<tr><th>组</th><th>包序(组内)</th><th>丢弃</th><th>额外延迟(ms)</th></tr>
</table>
<p><button onclick="runTest()">开始测试（SSE 流式）</button></p>
</div>

<div class="tabpane" id="pane1">
<h2>换源试跑（两台本地发送端，监看端沿用旧机 RTP 会话）</h2>
<p>编辑请求体（SSRC/起始序号/时间戳可独立设置；端口留 null 自动分配），
然后开始试跑。完整 Schema 见 <a href="/docs">/docs</a> 的 <code>POST /run/switch</code>。</p>
<textarea id="switch_body"></textarea>
<p>
  <button onclick="fillSwitch('lastloss')">旧机末包丢失（默认）</button>
  <button onclick="fillSwitch('cache')">旧机早停答·留存补发</button>
  <button onclick="fillSwitch('wrap')">序号/时间戳回绕</button>
  <button onclick="runSwitch()">开始换源试跑（SSE 流式）</button>
</p>
</div>

<div id="out">等待运行…</div>

<script>
const SWITCH_EXAMPLES = {
  lastloss: {
    old_sender: {ssrc: 12648430, start_seq: 100, start_timestamp: 16000,
                 media_port: null, feedback_port: null},
    new_sender: {ssrc: 25263450, start_seq: 50000, start_timestamp: 900000,
                 media_port: null, feedback_port: null},
    old_group_fault: {drop_offset: 3, delay_ms: 0},
    old_answer_after_switch_ms: 60,
    proxy_retain_bytes: 64
  },
  cache: {
    old_sender: {ssrc: 12648430, start_seq: 100, start_timestamp: 16000},
    new_sender: {ssrc: 25263450, start_seq: 50000, start_timestamp: 900000},
    old_group_fault: {drop_offset: 3, delay_ms: 0},
    old_answer_after_switch_ms: 0,
    proxy_retain_bytes: 64
  },
  wrap: {
    old_sender: {ssrc: 12648430, start_seq: 65533, start_timestamp: 4294967000},
    new_sender: {ssrc: 25263450, start_seq: 7, start_timestamp: 12345},
    old_group_fault: {drop_offset: 3, delay_ms: 0},
    old_answer_after_switch_ms: 60,
    proxy_retain_bytes: 64
  }
};
function fillSwitch(key) {
  document.getElementById('switch_body').value =
    JSON.stringify(SWITCH_EXAMPLES[key], null, 2);
}
fillSwitch('lastloss');
function showTab(i) {
  document.querySelectorAll('.tabpane').forEach((p, j) =>
    p.classList.toggle('active', i === j));
}
const table = document.getElementById('faults');
for (let g = 0; g < 2; g++) {
  for (let i = 0; i < 4; i++) {
    const tr = document.createElement('tr');
    tr.innerHTML = `<td>${g}</td><td>${i}</td>
      <td><input type="checkbox" class="drop" data-g="${g}" data-i="${i}"></td>
      <td><input type="number" min="0" class="delay" value="0"></td>`;
    table.appendChild(tr);
  }
}
async function streamSSE(url, body) {
  const out = document.getElementById('out');
  out.textContent = '';
  const resp = await fetch(url, {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body),
  });
  if (!resp.ok) {
    out.textContent = 'HTTP ' + resp.status + '\\n' + await resp.text();
    return;
  }
  const reader = resp.body.getReader();
  const dec = new TextDecoder();
  let buf = '';
  while (true) {
    const {value, done} = await reader.read();
    if (done) break;
    buf += dec.decode(value, {stream: true});
    const parts = buf.split('\\n\\n');
    buf = parts.pop();
    for (const p of parts) {
      const line = p.split('\\n').find(l => l.startsWith('data: '));
      if (!line) continue;
      out.textContent += JSON.stringify(JSON.parse(line.slice(6)), null, 1) + '\\n';
      out.scrollTop = out.scrollHeight;
    }
  }
}
function runTest() {
  const faults = [...document.querySelectorAll('#faults tr')].slice(1).map(tr => ({
    drop: tr.querySelector('.drop').checked,
    delay_ms: Number(tr.querySelector('.delay').value || 0),
  }));
  const body = {
    start_seq: Number(document.getElementById('start_seq').value),
    repair_mode: document.getElementById('repair_mode').value,
    faults,
  };
  streamSSE('/run', body);
}
function runSwitch() {
  let body;
  try {
    body = JSON.parse(document.getElementById('switch_body').value);
  } catch (e) {
    document.getElementById('out').textContent = 'JSON 解析失败: ' + e;
    return;
  }
  streamSSE('/run/switch', body);
}
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return _FORM_HTML
