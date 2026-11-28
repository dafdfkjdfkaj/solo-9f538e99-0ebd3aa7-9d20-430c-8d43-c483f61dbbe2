"""Encoder-switch senders: one paced group of four originals each.

Two instances run in a trial:

* the **old encoder** owns the RTP session the receiver is bound to. It
  answers old-group NACKs only until ``answer_until`` (the requested post-switch
  answer window); afterwards it goes silent while repairs already sent may
  still be in flight. At most one repair packet is ever emitted per group;
* the **new encoder** is a separate source with its own SSRC / sequence /
  timestamp space. The NACKs it receives carry session (old-SSRC) sequence
  numbers, so the proxy maps them back to its local offset before forwarding.

Both senders use real UDP sockets and their own local ports.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field

from .ports import udp_socket
from .rtp import (
    GROUP_SIZE,
    PT_RETX,
    build_media,
    build_retx,
    parse_nack,
    seq_add,
)


@dataclass
class SwitchSenderStats:
    original_packets_sent: int = 0
    repair_packets_sent: int = 0
    nacks_received: int = 0
    nacks_answered: int = 0
    nacks_ignored_budget: int = 0
    nacks_ignored_expired: int = 0
    nacks_ignored_unknown: int = 0


class _NackListener(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        self.queue.put_nowait(data)


@dataclass
class SwitchSender:
    role: str  # "old" or "new"
    media_sock: object
    fb_sock: object
    proxy_media_addr: tuple[str, int]
    ssrc: int
    base_seq: int
    base_ts: int
    ts_step: int
    interval_s: float
    t0: float
    start_offset: float  # planned send time of this sender's first packet
    payloads: list[bytes]
    emit: object
    answer_until: float | None = None  # old encoder only: loop-time deadline
    stats: SwitchSenderStats = field(default_factory=SwitchSenderStats)
    listener: _NackListener | None = None
    listener_transport: object = None
    _repair_used: bool = False
    _repaired_offset: int | None = None
    _stop: asyncio.Event = field(default_factory=asyncio.Event)
    _task: asyncio.Task | None = None

    def _send_original(self, offset: int, scheduled_at: float) -> None:
        seq = seq_add(self.base_seq, offset)
        ts = (self.base_ts + offset * self.ts_step) & 0xFFFFFFFF
        payload = self.payloads[offset]
        pkt = build_media(seq, ts, self.ssrc, payload)
        with contextlib.suppress(OSError):
            self.media_sock.sendto(pkt, self.proxy_media_addr)
        self.stats.original_packets_sent += 1
        self.emit(
            {
                "type": "packet_sent",
                "role": self.role,
                "kind": "original",
                "group": 0 if self.role == "old" else 1,
                "offset_in_group": offset,
                "seq_on_wire": seq,
                "timestamp_on_wire": ts,
                "ssrc_on_wire": self.ssrc,
                "payload": payload.decode(),
                "t_offset_ms": round((scheduled_at - self.t0) * 1000.0, 3),
            }
        )

    def _send_retransmission(self, offset: int, now: float) -> None:
        seq = seq_add(self.base_seq, offset)
        ts = (self.base_ts + offset * self.ts_step) & 0xFFFFFFFF
        payload = self.payloads[offset]
        pkt = build_retx(seq, ts, self.ssrc, payload)
        with contextlib.suppress(OSError):
            self.media_sock.sendto(pkt, self.proxy_media_addr)
        self._repair_used = True
        self._repaired_offset = offset
        self.stats.repair_packets_sent += 1
        self.stats.nacks_answered += 1
        self.emit(
            {
                "type": "packet_sent",
                "role": self.role,
                "kind": "retransmission",
                "group": 0 if self.role == "old" else 1,
                "offset_in_group": offset,
                "seq_on_wire": seq,
                "timestamp_on_wire": ts,
                "ssrc_on_wire": self.ssrc,
                "pt": PT_RETX,
                "payload": payload.decode(),
                "t_offset_ms": round((now - self.t0) * 1000.0, 3),
            }
        )

    def _handle_nack(self, data: bytes, now: float) -> None:
        try:
            nack_ssrc, missing_seq, _group = parse_nack(data)
        except ValueError:
            return
        self.stats.nacks_received += 1
        if nack_ssrc != self.ssrc:
            self.stats.nacks_ignored_unknown += 1
            return
        # The proxy maps NACK sequence numbers into this sender's local space.
        offset = (missing_seq - self.base_seq) & 0xFFFF
        if offset >= GROUP_SIZE:
            self.stats.nacks_ignored_unknown += 1
            return
        if self._repair_used and self._repaired_offset == offset:
            self.stats.nacks_ignored_budget += 1
            self.emit(
                {
                    "type": "nack_ignored",
                    "role": self.role,
                    "seq_on_wire": seq_add(self.base_seq, offset),
                    "reason": "already_retransmitted",
                    "t_offset_ms": round((now - self.t0) * 1000.0, 3),
                }
            )
            return
        if self._repair_used:
            self.stats.nacks_ignored_budget += 1
            self.emit(
                {
                    "type": "nack_ignored",
                    "role": self.role,
                    "seq_on_wire": seq_add(self.base_seq, offset),
                    "reason": "group_extra_budget_exhausted",
                    "t_offset_ms": round((now - self.t0) * 1000.0, 3),
                }
            )
            return
        if self.answer_until is not None and now > self.answer_until:
            # Old encoder answer window expired: stay silent.
            self.stats.nacks_ignored_expired += 1
            self.emit(
                {
                    "type": "nack_ignored",
                    "role": self.role,
                    "seq_on_wire": seq_add(self.base_seq, offset),
                    "reason": "answer_window_expired",
                    "t_offset_ms": round((now - self.t0) * 1000.0, 3),
                }
            )
            return
        self._send_retransmission(offset, now)

    async def _nack_worker(self) -> None:
        assert self.listener is not None
        while not self._stop.is_set():
            try:
                data = await asyncio.wait_for(self.listener.queue.get(), 0.05)
            except asyncio.TimeoutError:
                continue
            self._handle_nack(data, asyncio.get_running_loop().time())

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for offset in range(GROUP_SIZE):
            scheduled_at = self.t0 + self.start_offset + offset * self.interval_s
            loop.call_at(scheduled_at, self._send_original, offset, scheduled_at)
        worker = asyncio.create_task(self._nack_worker())
        self._task = worker
        try:
            await self._stop.wait()
        finally:
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
            self._task = None

    def request_stop(self) -> None:
        self._stop.set()

    async def aclose(self) -> None:
        self.request_stop()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        if self.listener_transport is not None:
            self.listener_transport.close()
        for s in (self.media_sock, self.fb_sock):
            if s is not None:
                with contextlib.suppress(OSError):
                    s.close()


async def start_switch_sender(
    *,
    role: str,
    host: str,
    ssrc: int,
    base_seq: int,
    base_ts: int,
    ts_step: int,
    media_port: int | None,
    feedback_port: int | None,
    proxy_media_addr: tuple[str, int],
    interval_s: float,
    t0: float,
    start_offset: float,
    payloads: list[bytes],
    emit,
    answer_until: float | None = None,
) -> SwitchSender:
    media_sock = udp_socket(host, media_port)
    fb_sock = udp_socket(host, feedback_port)
    loop = asyncio.get_running_loop()
    listener = _NackListener()
    fb_transport, _ = await loop.create_datagram_endpoint(
        lambda: listener, sock=fb_sock
    )
    return SwitchSender(
        role=role,
        media_sock=media_sock,
        fb_sock=fb_sock,
        proxy_media_addr=proxy_media_addr,
        ssrc=ssrc,
        base_seq=base_seq,
        base_ts=base_ts,
        ts_step=ts_step,
        interval_s=interval_s,
        t0=t0,
        start_offset=start_offset,
        payloads=payloads,
        emit=emit,
        answer_until=answer_until,
        listener=listener,
        listener_transport=fb_transport,
    )
