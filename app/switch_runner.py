"""Orchestration for one encoder-switch trial over real UDP.

Topology (all sockets on loopback, every sender its own UDP ports)::

  old encoder.media ─┐
                     ├─► proxy.media ─► receiver.media (old SSRC session)
  new encoder.media ─┘     (rewrite)
  receiver.fb ─► proxy.fb ─► old encoder.fb  (group 0 NACKs)
                          └► new encoder.fb  (group 1 NACKs, seq remapped)

The new group is paced immediately after the old group (one 20 ms slot after
the old group's last planned packet), so the session stays continuous.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator

from .ports import free_port
from .rtp import GROUP_SIZE, ts_add
from .switch_config import NUM_GROUPS, SwitchRequest
from .switch_proxy import SwitchFault, start_switch_proxy
from .switch_receiver import start_switch_receiver
from .switch_sender import start_switch_sender

HOST = "127.0.0.1"


def _sse(payload: dict) -> str:
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _pick_port(fixed: int | None) -> int:
    return fixed if fixed is not None else free_port(HOST)


async def run_switch_stream(req: SwitchRequest) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    t0 = loop.time() + 0.2  # setup breathing room
    interval_s = req.original_interval_ms / 1000.0

    # Timing plan (offsets relative to t0):
    #   old group first packet: 0
    #   new group first packet: GROUP_SIZE * interval (immediately after)
    old_start_offset = 0.0
    new_start_offset = GROUP_SIZE * interval_s
    new_first_at = t0 + new_start_offset
    answer_until = (
        new_first_at + req.old_answer_after_switch_ms / 1000.0
    )

    # Port layout (real UDP; fixed ports honored when supplied).
    receiver_media_port = free_port(HOST)
    proxy_media_port = free_port(HOST)
    proxy_fb_port = free_port(HOST)
    old_media_port = _pick_port(req.old_sender.media_port)
    old_fb_port = _pick_port(req.old_sender.feedback_port)
    new_media_port = _pick_port(req.new_sender.media_port)
    new_fb_port = _pick_port(req.new_sender.feedback_port)

    events: asyncio.Queue[dict] = asyncio.Queue()

    def emit(event: dict) -> None:
        events.put_nowait(event)

    old_payloads = [f"OLD-P{i}".encode() for i in range(GROUP_SIZE)]
    new_payloads = [f"NEW-P{i}".encode() for i in range(GROUP_SIZE)]

    session_base_seq = req.old_sender.start_seq
    session_base_ts = req.old_sender.start_timestamp
    planned_new_base_ts = ts_add(
        session_base_ts, GROUP_SIZE * req.timestamp_step
    )

    # Receiver first (the proxy needs its address), then proxy, then senders.
    receiver = await start_switch_receiver(
        host=HOST,
        media_port=receiver_media_port,
        session_ssrc=req.old_sender.ssrc,
        base_seq=session_base_seq,
        num_groups=NUM_GROUPS,
        t0=t0,
        interval_s=interval_s,
        deadline_s=req.group_deadline_ms / 1000.0,
        last_detect_s=req.last_packet_detect_ms / 1000.0,
        proxy_feedback_addr=(HOST, proxy_fb_port),
        emit=emit,
    )

    proxy = await start_switch_proxy(
        host=HOST,
        media_listen_port=proxy_media_port,
        feedback_listen_port=proxy_fb_port,
        receiver_media_addr=(HOST, receiver_media_port),
        old_fb_addr=(HOST, old_fb_port),
        new_fb_addr=(HOST, new_fb_port),
        old_media_endpoints={(HOST, old_media_port)},
        new_media_endpoints={(HOST, new_media_port)},
        old_ssrc=req.old_sender.ssrc,
        new_ssrc=req.new_sender.ssrc,
        old_base_seq=session_base_seq,
        new_base_seq_local=req.new_sender.start_seq,
        old_base_ts=session_base_ts,
        ts_step=req.timestamp_step,
        fault=SwitchFault(
            drop_offset=req.old_group_fault.drop_offset,
            delay_ms=req.old_group_fault.delay_ms,
        ),
        new_fault=(
            SwitchFault(
                drop_offset=req.new_group_fault.drop_offset,
                delay_ms=req.new_group_fault.delay_ms,
            )
            if req.new_group_fault is not None
            else None
        ),
        feedback_delay_ms=req.feedback_one_way_ms,
        repair_delay_ms=req.repair_one_way_ms,
        answer_until=answer_until,
        retain_byte_budget=req.proxy_retain_bytes,
        t0=t0,
        emit=emit,
    )

    old_sender = await start_switch_sender(
        role="old",
        host=HOST,
        ssrc=req.old_sender.ssrc,
        base_seq=req.old_sender.start_seq,
        base_ts=req.old_sender.start_timestamp,
        ts_step=req.timestamp_step,
        media_port=old_media_port,
        feedback_port=old_fb_port,
        proxy_media_addr=(HOST, proxy_media_port),
        interval_s=interval_s,
        t0=t0,
        start_offset=old_start_offset,
        payloads=old_payloads,
        emit=emit,
        answer_until=answer_until,
    )
    new_sender = await start_switch_sender(
        role="new",
        host=HOST,
        ssrc=req.new_sender.ssrc,
        base_seq=req.new_sender.start_seq,
        base_ts=req.new_sender.start_timestamp,
        ts_step=req.timestamp_step,
        media_port=new_media_port,
        feedback_port=new_fb_port,
        proxy_media_addr=(HOST, proxy_media_port),
        interval_s=interval_s,
        t0=t0,
        start_offset=new_start_offset,
        payloads=new_payloads,
        emit=emit,
    )

    # Run window: last group's deadline plus all delay/answer slack and a
    # tail so late repairs and proxy-cache answers are still observed.
    fault_delay_ms = req.old_group_fault.delay_ms
    if req.new_group_fault is not None:
        fault_delay_ms = max(fault_delay_ms, req.new_group_fault.delay_ms)
    end_at = (
        t0
        + (
            GROUP_SIZE * req.original_interval_ms
            + req.group_deadline_ms
            + max(
                req.old_answer_after_switch_ms,
                req.feedback_one_way_ms + req.repair_one_way_ms,
                fault_delay_ms,
            )
            + 250
        )
        / 1000.0
    )

    config_event = {
        "type": "switch_started",
        "session": {
            "ssrc": req.old_sender.ssrc,
            "base_seq": session_base_seq,
            "base_timestamp": session_base_ts,
            "planned_new_base_timestamp": planned_new_base_ts,
        },
        "old_sender": {
            "ssrc": req.old_sender.ssrc,
            "start_seq": req.old_sender.start_seq,
            "start_timestamp": req.old_sender.start_timestamp,
            "media_port": old_media_port,
            "feedback_port": old_fb_port,
        },
        "new_sender": {
            "ssrc": req.new_sender.ssrc,
            "start_seq": req.new_sender.start_seq,
            "start_timestamp": req.new_sender.start_timestamp,
            "media_port": new_media_port,
            "feedback_port": new_fb_port,
            "planned_first_offset_ms": new_start_offset * 1000.0,
        },
        "old_answer_after_switch_ms": req.old_answer_after_switch_ms,
        "proxy_retain_bytes": req.proxy_retain_bytes,
        "original_interval_ms": req.original_interval_ms,
        "timestamp_step": req.timestamp_step,
        "feedback_one_way_ms": req.feedback_one_way_ms,
        "repair_one_way_ms": req.repair_one_way_ms,
        "group_deadline_ms": req.group_deadline_ms,
        "old_group_fault": req.old_group_fault.model_dump(),
        "new_group_fault": (
            req.new_group_fault.model_dump()
            if req.new_group_fault is not None
            else None
        ),
        "ports": {
            "proxy_media": proxy_media_port,
            "proxy_feedback": proxy_fb_port,
            "receiver_media": receiver_media_port,
        },
    }
    yield _sse(config_event)

    old_task = asyncio.create_task(old_sender.run())
    new_task = asyncio.create_task(new_sender.run())
    receiver_task = asyncio.create_task(receiver.run())

    delivered: set[int] = set()
    try:
        while True:
            remaining = end_at - loop.time()
            if remaining <= 0:
                break
            try:
                event = await asyncio.wait_for(events.get(), timeout=remaining)
            except asyncio.TimeoutError:
                break
            if event.get("type") == "group_delivered":
                delivered.add(event["group"])
            yield _sse(event)
    finally:
        while not events.empty():
            yield _sse(events.get_nowait())
        old_sender.request_stop()
        new_sender.request_stop()
        receiver.request_stop()
        for t in (old_task, new_task, receiver_task):
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
        with contextlib.suppress(OSError):
            await old_sender.aclose()
        with contextlib.suppress(OSError):
            await new_sender.aclose()
        with contextlib.suppress(OSError):
            await receiver.aclose()
        await proxy.aclose()

    summary = {
        "type": "switch_finished",
        "receiver": receiver.stats.__dict__,
        "old_sender": old_sender.stats.__dict__,
        "new_sender": new_sender.stats.__dict__,
        "proxy": proxy.stats.__dict__,
        "proxy_retention": proxy.retention_summary(),
        "groups_delivered": sorted(delivered),
        "session_continuity": {
            "expected_new_group_base_seq": (
                (session_base_seq + GROUP_SIZE) & 0xFFFF
            ),
            "expected_new_group_base_timestamp": planned_new_base_ts,
        },
    }
    yield _sse(summary)
    yield _sse({"type": "stream_end"})
