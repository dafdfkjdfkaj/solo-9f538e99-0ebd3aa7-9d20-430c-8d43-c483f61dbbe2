"""Monitoring receiver for the encoder-switch trial.

It is bound to exactly **one RTP session**: the old encoder's SSRC. The new
encoder's packets only arrive because the proxy rewrote their headers, so an
SSRC mismatch means a foreign packet and is rejected. Delivery keeps the
media order: a completed new group is held behind the old group and only
delivered once the old group has been delivered (complete or flagged
incomplete at its 150 ms deadline). All sequence/timestamp math handles the
16-bit and 32-bit wrap-around.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field

from .ports import udp_socket
from .rtp import (
    GROUP_SIZE,
    NACK_LEN,
    PT_FEC,
    PT_RETX,
    RtpPacket,
    build_nack,
    group_base_seq,
    parse_rtp,
    seq_add,
    seq_diff,
)


@dataclass
class SwitchGroupState:
    index: int
    base_seq: int
    planned_first: float
    deadline: float
    slots: list[bytes | None] = field(
        default_factory=lambda: [None] * GROUP_SIZE
    )
    sources: list[str | None] = field(
        default_factory=lambda: [None] * GROUP_SIZE
    )
    nacked: set[int] = field(default_factory=set)
    delivered: bool = False
    delivered_at: float | None = None


@dataclass
class SwitchReceiverStats:
    originals_received: int = 0
    retransmissions_received: int = 0
    nacks_sent: int = 0
    groups_delivered_complete: int = 0
    groups_delivered_incomplete: int = 0
    late_packets_ignored: int = 0
    ssrc_mismatch_dropped: int = 0


class _MediaListener(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        self.queue.put_nowait(data)


@dataclass
class SwitchReceiver:
    media_sock: object
    fb_sock: object
    proxy_feedback_addr: tuple[str, int]
    session_ssrc: int
    base_seq: int
    num_groups: int
    t0: float
    interval_s: float
    deadline_s: float
    last_detect_s: float
    emit: object
    stats: SwitchReceiverStats = field(default_factory=SwitchReceiverStats)
    groups: dict[int, SwitchGroupState] = field(default_factory=dict)
    listener: _MediaListener | None = None
    transport: object = None
    _stop: asyncio.Event = field(default_factory=asyncio.Event)
    _deadline_handles: dict[int, asyncio.TimerHandle] = field(default_factory=dict)
    _last_detect_handles: dict[int, asyncio.TimerHandle] = field(
        default_factory=dict
    )
    _task: asyncio.Task | None = None

    def __post_init__(self) -> None:
        for g in range(self.num_groups):
            base = group_base_seq(self.base_seq, g)
            planned_first = self.t0 + g * GROUP_SIZE * self.interval_s
            self.groups[g] = SwitchGroupState(
                index=g,
                base_seq=base,
                planned_first=planned_first,
                deadline=planned_first + self.deadline_s,
            )

    def _now(self) -> float:
        return asyncio.get_running_loop().time()

    def _ms(self, t: float | None = None) -> float:
        return round(((t or self._now()) - self.t0) * 1000.0, 3)

    # ------------------------------------------------------------------- nack
    def _send_nack(self, group: int, seq: int) -> None:
        st = self.groups[group]
        if seq in st.nacked:
            return
        pkt = build_nack(self.session_ssrc, seq, group)
        with contextlib.suppress(OSError):
            self.fb_sock.sendto(pkt, self.proxy_feedback_addr)
        st.nacked.add(seq)
        self.stats.nacks_sent += 1
        self.emit(
            {
                "type": "nack_sent",
                "group": group,
                "seq": seq,
                "ssrc": self.session_ssrc,
                "t_offset_ms": self._ms(),
            }
        )

    # --------------------------------------------------------------- delivery
    def _previous_groups_delivered(self, group: int) -> bool:
        return all(
            self.groups[g].delivered for g in range(group) if g in self.groups
        )

    def _maybe_deliver(self, group: int) -> None:
        st = self.groups[group]
        if st.delivered or any(p is None for p in st.slots):
            return
        if not self._previous_groups_delivered(group):
            # Keep media order: the new group waits behind the old one.
            return
        self._deliver(group)
        # Delivering this group may unblock the next one (already complete).
        nxt = group + 1
        if nxt in self.groups:
            self._maybe_deliver(nxt)

    def _deliver(self, group: int) -> None:
        st = self.groups[group]
        if st.delivered:
            return
        st.delivered = True
        now = self._now()
        st.delivered_at = now
        for handles in (self._deadline_handles, self._last_detect_handles):
            handle = handles.pop(group, None)
            if handle is not None:
                handle.cancel()

        missing = [i for i, p in enumerate(st.slots) if p is None]
        complete = not missing
        if complete:
            self.stats.groups_delivered_complete += 1
        else:
            self.stats.groups_delivered_incomplete += 1
        items = [
            {
                "seq": seq_add(st.base_seq, i),
                "payload": p.decode(errors="replace") if p else None,
                "source": st.sources[i] if p else None,
                "missing": p is None,
            }
            for i, p in enumerate(st.slots)
        ]
        self.emit(
            {
                "type": "group_delivered",
                "group": group,
                "complete": complete,
                "missing_seqs": [seq_add(st.base_seq, i) for i in missing],
                "planned_first_offset_ms": self._ms(st.planned_first),
                "deadline_offset_ms": self._ms(st.deadline),
                "delivered_offset_ms": self._ms(now),
                "within_deadline": now <= st.deadline + 1e-6,
                "items": items,
            }
        )

    # ---------------------------------------------------------------- timers
    def _on_last_detect(self, group: int) -> None:
        self._last_detect_handles.pop(group, None)
        st = self.groups[group]
        if st.delivered:
            return
        if st.slots[GROUP_SIZE - 1] is None:
            self._send_nack(group, seq_add(st.base_seq, GROUP_SIZE - 1))

    def _on_deadline(self, group: int) -> None:
        self._deadline_handles.pop(group, None)
        st = self.groups[group]
        if st.delivered:
            return
        if not self._previous_groups_delivered(group):
            # The predecessor must settle first; re-check momentarily.
            self._deadline_handles[group] = asyncio.get_running_loop().call_later(
                self.interval_s, self._on_deadline, group
            )
            return
        self._deliver(group)
        nxt = group + 1
        if nxt in self.groups:
            self._maybe_deliver(nxt)

    # ------------------------------------------------------------ packet path
    def _handle_rtp(self, pkt: RtpPacket) -> None:
        now = self._now()
        if pkt.ssrc != self.session_ssrc:
            # One session only: foreign-SSRC traffic is rejected outright.
            self.stats.ssrc_mismatch_dropped += 1
            self.emit(
                {
                    "type": "ssrc_mismatch_dropped",
                    "observed_header": pkt.header_dict(),
                    "expected_ssrc": self.session_ssrc,
                    "t_offset_ms": self._ms(now),
                }
            )
            return

        if pkt.payload_type == PT_FEC:
            # The switch trial is NACK-only; FEC is not expected.
            return

        group = (seq_diff(pkt.seq, self.base_seq) // GROUP_SIZE)
        if group not in self.groups:
            return
        st = self.groups[group]
        offset = seq_diff(pkt.seq, st.base_seq)
        if not 0 <= offset < GROUP_SIZE:
            return

        header = pkt.header_dict()
        if st.delivered:
            self.stats.late_packets_ignored += 1
            self.emit(
                {
                    "type": "late_packet_ignored",
                    "group": group,
                    "seq": pkt.seq,
                    "payload_type": pkt.payload_type,
                    "observed_header": header,
                    "t_offset_ms": self._ms(now),
                }
            )
            return

        if pkt.payload_type == PT_RETX:
            self.stats.retransmissions_received += 1
            source = "retransmission"
            body = (
                pkt.payload[1:]
                if pkt.payload and pkt.payload[0] == 1
                else pkt.payload
            )
            kind = "retx_received"
        else:
            self.stats.originals_received += 1
            source = "original"
            body = pkt.payload
            kind = "original_received"

        if st.slots[offset] is None:
            st.slots[offset] = body
            st.sources[offset] = source
        self.emit(
            {
                "type": kind,
                "group": group,
                "seq": pkt.seq,
                "payload": body.decode(errors="replace"),
                "rtp_header": header,
                "t_offset_ms": self._ms(now),
            }
        )

        # Gap detection: every still-empty lower slot is a lost packet.
        for lower in range(offset):
            if st.slots[lower] is None:
                self._send_nack(group, seq_add(st.base_seq, lower))

        self._maybe_deliver(group)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for g, st in self.groups.items():
            self._deadline_handles[g] = loop.call_at(
                st.deadline, self._on_deadline, g
            )
            detect_at = (
                st.planned_first
                + (GROUP_SIZE - 1) * self.interval_s
                + self.last_detect_s
            )
            self._last_detect_handles[g] = loop.call_at(
                detect_at, self._on_last_detect, g
            )
        worker = asyncio.create_task(self._worker())
        self._task = worker
        try:
            await self._stop.wait()
        finally:
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
            self._task = None

    async def _worker(self) -> None:
        assert self.listener is not None
        while True:
            data = await self.listener.queue.get()
            if len(data) >= NACK_LEN:
                try:
                    pkt = parse_rtp(data)
                except ValueError:
                    continue
                self._handle_rtp(pkt)

    def request_stop(self) -> None:
        self._stop.set()

    async def aclose(self) -> None:
        self.request_stop()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        for handles in (self._deadline_handles, self._last_detect_handles):
            for h in list(handles.values()):
                h.cancel()
        if self.transport is not None:
            self.transport.close()
        for s in (self.media_sock, self.fb_sock):
            with contextlib.suppress(OSError):
                s.close()


async def start_switch_receiver(
    *,
    host: str,
    media_port: int,
    session_ssrc: int,
    base_seq: int,
    num_groups: int,
    t0: float,
    interval_s: float,
    deadline_s: float,
    last_detect_s: float,
    proxy_feedback_addr: tuple[str, int],
    emit,
) -> SwitchReceiver:
    media_sock = udp_socket(host, media_port)
    fb_sock = udp_socket(host)
    loop = asyncio.get_running_loop()
    listener = _MediaListener()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: listener, sock=media_sock
    )
    return SwitchReceiver(
        media_sock=media_sock,
        fb_sock=fb_sock,
        proxy_feedback_addr=proxy_feedback_addr,
        session_ssrc=session_ssrc,
        base_seq=base_seq,
        num_groups=num_groups,
        t0=t0,
        interval_s=interval_s,
        deadline_s=deadline_s,
        last_detect_s=last_detect_s,
        emit=emit,
        listener=listener,
        transport=transport,
    )
