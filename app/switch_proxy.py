"""Forwarding proxy for the encoder-switch trial.

Beyond plain relaying it owns four switch-specific responsibilities:

1. **Session continuity (header rewrite).** Packets from the new encoder carry
   its own SSRC/sequence/timestamp space. They are rewritten onto the
   receiver's single continuous RTP session: the old SSRC, and the sequence
   number / timestamp that continue the old group's media order and step
   (both 16-bit sequence and 32-bit timestamp arithmetic handle wrap-around).
2. **Old-group retention.** Original old-encoder payloads that pass the fault
   table are cached up to a byte budget; the high-water mark is reported.
3. **NACK routing.** Receiver NACKs arrive on the feedback socket, take the
   fixed 20 ms one-way delay, then go to the encoder that owns the group.
   New-group NACKs have their sequence number mapped into the new encoder's
   local space.
4. **Post-switch retransmission answers.** An old-group NACK whose encoder
   answer window has expired is answered from the retained cache (the answer
   is the old encoder's own original content). At most one repair packet is
   ever emitted per group, regardless of source.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field

from .ports import udp_socket
from .rtp import (
    GROUP_SIZE,
    PT_FEC,
    PT_RETX,
    RtpPacket,
    build_nack,
    build_retx,
    parse_nack,
    parse_rtp,
    seq_add,
    ts_add,
)


@dataclass
class SwitchFault:
    drop_offset: int | None
    delay_ms: int


@dataclass
class SwitchProxyStats:
    media_in: int = 0
    media_out: int = 0
    media_dropped: int = 0
    media_delayed: int = 0
    nack_in: int = 0
    nack_routed_old: int = 0
    nack_routed_new: int = 0
    nack_answered_from_cache: int = 0
    nack_unanswerable: int = 0
    headers_rewritten: int = 0
    retain_added: int = 0
    retain_evicted_budget: int = 0
    retain_removed: int = 0


class _SwitchMediaRelay(asyncio.DatagramProtocol):
    def __init__(self, proxy: "SwitchProxy") -> None:
        self._p = proxy
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self._p._on_media(data, addr)


class _SwitchFeedbackRelay(asyncio.DatagramProtocol):
    def __init__(self, proxy: "SwitchProxy") -> None:
        self._p = proxy
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        self._p._on_feedback(data)


@dataclass
class SwitchProxy:
    loop: asyncio.AbstractEventLoop
    host: str
    receiver_media_addr: tuple[str, int]
    old_fb_addr: tuple[str, int]
    new_fb_addr: tuple[str, int]
    old_media_endpoints: set[tuple[str, int]]
    new_media_endpoints: set[tuple[str, int]]
    old_ssrc: int
    new_ssrc: int
    old_base_seq: int
    new_base_seq_local: int
    old_base_ts: int
    ts_step: int
    fault: SwitchFault
    new_fault: SwitchFault | None
    feedback_delay_s: float
    repair_delay_s: float
    answer_until: float
    retain_byte_budget: int
    t0: float
    emit: object
    media_listen_port: int = 0
    feedback_listen_port: int = 0
    stats: SwitchProxyStats = field(default_factory=SwitchProxyStats)
    media_in_sock: object = None
    media_out_sock: object = None
    fb_in_sock: object = None
    fb_out_sock: object = None
    media_transport: object = None
    fb_transport: object = None
    # offset -> original old-encoder payload bytes
    _retain: dict[int, bytes] = field(default_factory=dict)
    _retain_bytes: int = 0
    _retain_peak_bytes: int = 0
    _retain_peak_entries: int = 0
    _group_repair_used: dict[int, bool] = field(
        default_factory=lambda: {0: False, 1: False}
    )

    # ------------------------------------------------------------------ media
    def _on_media(self, data: bytes, addr: tuple) -> None:
        self.stats.media_in += 1
        try:
            pkt = parse_rtp(data)
        except ValueError:
            return

        if addr in self.old_media_endpoints or pkt.ssrc == self.old_ssrc:
            self._on_old_media(pkt, data)
        elif addr in self.new_media_endpoints or pkt.ssrc == self.new_ssrc:
            self._on_new_media(pkt)
        else:
            # Unknown source: do not inject foreign traffic into the session.
            self.emit(
                {
                    "type": "proxy_unknown_source",
                    "addr": list(addr),
                    "ssrc": pkt.ssrc,
                    "t_offset_ms": self._ms(),
                }
            )

    def _on_old_media(self, pkt: RtpPacket, raw: bytes) -> None:
        if pkt.payload_type in (PT_RETX, PT_FEC):
            # Old-encoder repair: faults never apply, only the repair delay.
            self._schedule_repair(raw, source="old_encoder")
            return

        offset = (pkt.seq - self.old_base_seq) & 0xFFFF
        if offset >= GROUP_SIZE:
            self._forward_media(raw)
            return
        # Retain a copy *before* fault injection: the cache must be able to
        # answer for a packet the proxy itself dropped, subject to the byte
        # budget (an over-budget packet is simply not retained).
        self._retain_store(offset, pkt.payload)
        rule_hit = self.fault.drop_offset == offset
        if rule_hit:
            if self.fault.drop_offset is not None and self.fault.delay_ms <= 0:
                self.stats.media_dropped += 1
                self.emit(
                    {
                        "type": "proxy_packet_dropped",
                        "group": 0,
                        "offset_in_group": offset,
                        "seq": pkt.seq,
                        "t_offset_ms": self._ms(),
                    }
                )
                return
            self.stats.media_delayed += 1
            self.loop.call_later(
                self.fault.delay_ms / 1000.0, self._forward_media, raw
            )
            return
        self._forward_media(raw)

    def _on_new_media(self, pkt: RtpPacket) -> None:
        local_offset = (pkt.seq - self.new_base_seq_local) & 0xFFFF
        if local_offset >= GROUP_SIZE:
            return
        session_seq = seq_add(self.old_base_seq, GROUP_SIZE + local_offset)
        session_ts = ts_add(
            self.old_base_ts, (GROUP_SIZE + local_offset) * self.ts_step
        )
        rewritten = RtpPacket(
            version=pkt.version,
            payload_type=pkt.payload_type,
            seq=session_seq,
            timestamp=session_ts,
            ssrc=self.old_ssrc,
            payload=pkt.payload,
            marker=pkt.marker,
            padding=pkt.padding,
            extension=pkt.extension,
            csrc_count=pkt.csrc_count,
        ).encode()
        self.stats.headers_rewritten += 1
        self.emit(
            {
                "type": "proxy_header_rewritten",
                "group": 1,
                "offset_in_group": local_offset,
                "from": {
                    "ssrc": pkt.ssrc,
                    "sequence_number": pkt.seq,
                    "timestamp": pkt.timestamp,
                    "payload_type": pkt.payload_type,
                },
                "to": {
                    "ssrc": self.old_ssrc,
                    "sequence_number": session_seq,
                    "timestamp": session_ts,
                    "payload_type": pkt.payload_type,
                },
                "t_offset_ms": self._ms(),
            }
        )
        if pkt.payload_type in (PT_RETX, PT_FEC):
            self._schedule_repair(rewritten, source="new_encoder")
            return
        if self.new_fault is not None and self.new_fault.drop_offset == local_offset:
            if self.new_fault.drop_offset is not None and self.new_fault.delay_ms <= 0:
                self.stats.media_dropped += 1
                self.emit(
                    {
                        "type": "proxy_packet_dropped",
                        "group": 1,
                        "offset_in_group": local_offset,
                        "seq": session_seq,
                        "t_offset_ms": self._ms(),
                    }
                )
                return
            self.stats.media_delayed += 1
            self.loop.call_later(
                self.new_fault.delay_ms / 1000.0, self._forward_media, rewritten
            )
            return
        self._forward_media(rewritten)

    def _schedule_repair(self, raw: bytes, source: str) -> None:
        if self.repair_delay_s > 0:
            self.loop.call_later(
                self.repair_delay_s, self._emit_repair, raw, source
            )
        else:
            self._emit_repair(raw, source)

    def _emit_repair(self, raw: bytes, source: str) -> None:
        try:
            pkt = parse_rtp(raw)
        except ValueError:
            return
        session_offset = (pkt.seq - self.old_base_seq) & 0xFFFF
        group = 0 if session_offset < GROUP_SIZE else 1
        # The group's single-repair budget was committed when the NACK was
        # answered (see _handle_nack); here the repair is only forwarded.
        self._forward_media(raw)
        self.emit(
            {
                "type": "repair_sent",
                "group": group,
                "seq": pkt.seq,
                "source": source,
                "payload": pkt.payload[1:].decode(errors="replace")
                if pkt.payload
                else "",
                "t_offset_ms": self._ms(),
            }
        )

    def _forward_media(self, raw: bytes) -> None:
        with contextlib.suppress(OSError):
            self.media_out_sock.sendto(raw, self.receiver_media_addr)
        self.stats.media_out += 1

    # --------------------------------------------------------------- retention
    def _retain_store(self, offset: int, payload: bytes) -> None:
        if offset in self._retain:
            return
        size = len(payload)
        if self._retain_bytes + size > self.retain_byte_budget:
            self.stats.retain_evicted_budget += 1
            self.emit(
                {
                    "type": "retain_budget_exceeded",
                    "group": 0,
                    "offset_in_group": offset,
                    "payload_bytes": size,
                    "retained_bytes": self._retain_bytes,
                    "budget_bytes": self.retain_byte_budget,
                    "t_offset_ms": self._ms(),
                }
            )
            return
        self._retain[offset] = payload
        self._retain_bytes += size
        self.stats.retain_added += 1
        if (
            self._retain_bytes > self._retain_peak_bytes
            or len(self._retain) > self._retain_peak_entries
        ):
            self._retain_peak_bytes = max(
                self._retain_peak_bytes, self._retain_bytes
            )
            self._retain_peak_entries = max(
                self._retain_peak_entries, len(self._retain)
            )
        self.emit(
            {
                "type": "retain_stored",
                "group": 0,
                "offset_in_group": offset,
                "payload_bytes": size,
                "retained_bytes": self._retain_bytes,
                "entries": len(self._retain),
                "t_offset_ms": self._ms(),
            }
        )

    def _retain_take(self, offset: int) -> bytes | None:
        payload = self._retain.pop(offset, None)
        if payload is None:
            return None
        self._retain_bytes -= len(payload)
        self.stats.retain_removed += 1
        self.emit(
            {
                "type": "retain_removed",
                "group": 0,
                "offset_in_group": offset,
                "payload_bytes": len(payload),
                "retained_bytes": self._retain_bytes,
                "entries": len(self._retain),
                "t_offset_ms": self._ms(),
            }
        )
        return payload

    # ---------------------------------------------------------------- feedback
    def _on_feedback(self, data: bytes) -> None:
        try:
            ssrc, missing_seq, group = parse_nack(data)
        except ValueError:
            return
        self.stats.nack_in += 1
        if self.feedback_delay_s > 0:
            self.loop.call_later(
                self.feedback_delay_s, self._handle_nack, ssrc, missing_seq, group
            )
        else:
            self._handle_nack(ssrc, missing_seq, group)

    def _handle_nack(self, ssrc: int, missing_seq: int, group: int) -> None:
        if group not in (0, 1):
            return
        if self._group_repair_used[group]:
            # One repair per group, regardless of which source would answer.
            # The budget is committed when the first NACK is answered, even
            # though the repair itself is still in its 20 ms delay queue.
            self.emit(
                {
                    "type": "nack_ignored",
                    "group": group,
                    "seq": missing_seq,
                    "reason": "group_repair_budget_exhausted",
                    "t_offset_ms": self._ms(),
                }
            )
            return
        if group == 0:
            self._handle_old_group_nack(missing_seq)
        else:
            self._handle_new_group_nack(missing_seq)

    def _handle_old_group_nack(self, missing_seq: int) -> None:
        offset = (missing_seq - self.old_base_seq) & 0xFFFF
        now = self.loop.time()
        if now <= self.answer_until:
            # Old encoder still answers: forward the NACK untouched (it
            # already carries the old SSRC and old sequence space).
            self._group_repair_used[0] = True
            self.stats.nack_routed_old += 1
            self._send_feedback(
                build_nack(self.old_ssrc, missing_seq, 0), self.old_fb_addr
            )
            self.emit(
                {
                    "type": "nack_routed",
                    "group": 0,
                    "seq": missing_seq,
                    "to": "old_encoder",
                    "t_offset_ms": self._ms(),
                }
            )
            return
        # Answer window expired: answer from retained old content ourselves.
        payload = self._retain_take(offset)
        if payload is None:
            self.stats.nack_unanswerable += 1
            self.emit(
                {
                    "type": "nack_unanswerable",
                    "group": 0,
                    "seq": missing_seq,
                    "reason": "answer_window_expired_and_not_retained",
                    "t_offset_ms": self._ms(),
                }
            )
            return
        # Commit the group's single-repair budget up front.
        self._group_repair_used[0] = True
        self.stats.nack_answered_from_cache += 1
        ts = ts_add(self.old_base_ts, offset * self.ts_step)
        pkt = build_retx(missing_seq, ts, self.old_ssrc, payload)
        self._schedule_repair(pkt, source="proxy_retain_cache")

    def _handle_new_group_nack(self, missing_seq: int) -> None:
        session_offset = (missing_seq - self.old_base_seq) & 0xFFFF
        local_offset = session_offset - GROUP_SIZE
        if not 0 <= local_offset < GROUP_SIZE:
            self.stats.nack_unanswerable += 1
            return
        local_seq = seq_add(self.new_base_seq_local, local_offset)
        self._group_repair_used[1] = True
        self.stats.nack_routed_new += 1
        # Rewrite into the new encoder's local SSRC/sequence space.
        self._send_feedback(
            build_nack(self.new_ssrc, local_seq, 0), self.new_fb_addr
        )
        self.emit(
            {
                "type": "nack_routed",
                "group": 1,
                "seq": missing_seq,
                "mapped_to_seq": local_seq,
                "to": "new_encoder",
                "t_offset_ms": self._ms(),
            }
        )

    def _send_feedback(self, data: bytes, addr: tuple[str, int]) -> None:
        with contextlib.suppress(OSError):
            self.fb_out_sock.sendto(data, addr)

    def _ms(self) -> float:
        return round((self.loop.time() - self.t0) * 1000.0, 3)

    def retention_summary(self) -> dict:
        return {
            "budget_bytes": self.retain_byte_budget,
            "retained_bytes": self._retain_bytes,
            "retained_entries": len(self._retain),
            "peak_bytes": self._retain_peak_bytes,
            "peak_entries": self._retain_peak_entries,
            "retained_offsets": sorted(self._retain),
        }

    async def aclose(self) -> None:
        if self.media_transport is not None:
            self.media_transport.close()
        if self.fb_transport is not None:
            self.fb_transport.close()
        for s in (self.media_in_sock, self.media_out_sock,
                  self.fb_in_sock, self.fb_out_sock):
            if s is not None:
                with contextlib.suppress(OSError):
                    s.close()


async def start_switch_proxy(
    *,
    host: str,
    media_listen_port: int,
    feedback_listen_port: int,
    receiver_media_addr: tuple[str, int],
    old_fb_addr: tuple[str, int],
    new_fb_addr: tuple[str, int],
    old_media_endpoints: set[tuple[str, int]],
    new_media_endpoints: set[tuple[str, int]],
    old_ssrc: int,
    new_ssrc: int,
    old_base_seq: int,
    new_base_seq_local: int,
    old_base_ts: int,
    ts_step: int,
    fault: SwitchFault,
    new_fault: SwitchFault | None,
    feedback_delay_ms: int,
    repair_delay_ms: int,
    answer_until: float,
    retain_byte_budget: int,
    t0: float,
    emit,
) -> SwitchProxy:
    loop = asyncio.get_running_loop()
    media_in_sock = udp_socket(host, media_listen_port)
    media_out_sock = udp_socket(host)
    fb_in_sock = udp_socket(host, feedback_listen_port)
    fb_out_sock = udp_socket(host)

    proxy = SwitchProxy(
        loop=loop,
        host=host,
        receiver_media_addr=receiver_media_addr,
        old_fb_addr=old_fb_addr,
        new_fb_addr=new_fb_addr,
        old_media_endpoints=old_media_endpoints,
        new_media_endpoints=new_media_endpoints,
        old_ssrc=old_ssrc,
        new_ssrc=new_ssrc,
        old_base_seq=old_base_seq,
        new_base_seq_local=new_base_seq_local,
        old_base_ts=old_base_ts,
        ts_step=ts_step,
        fault=fault,
        new_fault=new_fault,
        feedback_delay_s=feedback_delay_ms / 1000.0,
        repair_delay_s=repair_delay_ms / 1000.0,
        answer_until=answer_until,
        retain_byte_budget=retain_byte_budget,
        t0=t0,
        emit=emit,
        media_listen_port=media_listen_port,
        feedback_listen_port=feedback_listen_port,
        media_in_sock=media_in_sock,
        media_out_sock=media_out_sock,
        fb_in_sock=fb_in_sock,
        fb_out_sock=fb_out_sock,
    )
    media_transport, _ = await loop.create_datagram_endpoint(
        lambda: _SwitchMediaRelay(proxy), sock=media_in_sock
    )
    fb_transport, _ = await loop.create_datagram_endpoint(
        lambda: _SwitchFeedbackRelay(proxy), sock=fb_in_sock
    )
    proxy.media_transport = media_transport
    proxy.fb_transport = fb_transport
    return proxy
