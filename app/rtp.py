"""Minimal RTP packet codecs plus the custom feedback and repair formats.

Wire formats
------------
* Original media packet: plain RTP (RFC 3550), PT=96, 12-byte header,
  ASCII payload such as ``G0-P0``.
* Retransmitted media packet (RFC 4588 style): RTP header with PT=97 and the
  *same* sequence number as the original, payload is byte 0x01 followed by the
  original payload. The proxy treats these as repair packets (fixed delay,
  no fault table).
* XOR redundancy packet: RTP header with PT=98, payload is byte 0x02 followed
  by the XOR of the four original payloads (zero padded).
* Feedback packet (custom, on a separate UDP socket): magic b"NACK" +
  4-byte sender ssrc + 2-byte big-endian missing sequence number +
  2-byte group index.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

PT_MEDIA = 96
PT_RETX = 97
PT_FEC = 98

RTP_VERSION = 2
RTP_HEADER_LEN = 12
NACK_MAGIC = b"NACK"
NACK_LEN = 12
SEQ_MOD = 1 << 16
SEQ_MASK = SEQ_MOD - 1
GROUP_SIZE = 4


@dataclass(frozen=True)
class RtpPacket:
    version: int
    payload_type: int
    seq: int
    timestamp: int
    ssrc: int
    payload: bytes
    marker: int = 0
    padding: int = 0
    extension: int = 0
    csrc_count: int = 0

    def encode(self) -> bytes:
        b0 = (
            (self.version << 6)
            | ((self.padding & 1) << 5)
            | ((self.extension & 1) << 4)
            | (self.csrc_count & 0x0F)
        )
        b1 = ((self.marker & 1) << 7) | (self.payload_type & 0x7F)
        header = struct.pack(
            "!BBHII",
            b0,
            b1,
            self.seq & SEQ_MASK,
            self.timestamp & 0xFFFFFFFF,
            self.ssrc & 0xFFFFFFFF,
        )
        return header + self.payload

    def header_dict(self) -> dict:
        """The full on-wire RTP header as actually observed by the receiver."""
        return {
            "version": self.version,
            "padding": self.padding,
            "extension": self.extension,
            "csrc_count": self.csrc_count,
            "marker": self.marker,
            "payload_type": self.payload_type,
            "sequence_number": self.seq,
            "timestamp": self.timestamp,
            "ssrc": self.ssrc,
        }


def parse_rtp(data: bytes) -> RtpPacket:
    if len(data) < RTP_HEADER_LEN:
        raise ValueError("datagram shorter than RTP header")
    b0, b1, seq, ts, ssrc = struct.unpack("!BBHII", data[:RTP_HEADER_LEN])
    version = b0 >> 6
    if version != RTP_VERSION:
        raise ValueError("not an RTPv2 packet")
    return RtpPacket(
        version=version,
        payload_type=b1 & 0x7F,
        seq=seq,
        timestamp=ts,
        ssrc=ssrc,
        payload=data[RTP_HEADER_LEN:],
        marker=(b1 >> 7) & 1,
        padding=(b0 >> 5) & 1,
        extension=(b0 >> 4) & 1,
        csrc_count=b0 & 0x0F,
    )


def build_media(seq: int, ts: int, ssrc: int, payload: bytes) -> bytes:
    return RtpPacket(RTP_VERSION, PT_MEDIA, seq, ts, ssrc, payload).encode()


def build_retx(seq: int, ts: int, ssrc: int, original_payload: bytes) -> bytes:
    # 0x01 tag so the receiver can tell repair frames apart from originals.
    return RtpPacket(
        RTP_VERSION, PT_RETX, seq, ts, ssrc, b"\x01" + original_payload
    ).encode()


def build_fec(seq: int, ts: int, ssrc: int, xor_payload: bytes) -> bytes:
    return RtpPacket(
        RTP_VERSION, PT_FEC, seq, ts, ssrc, b"\x02" + xor_payload
    ).encode()


def build_nack(ssrc: int, missing_seq: int, group_index: int) -> bytes:
    return struct.pack(
        "!4sIHH",
        NACK_MAGIC,
        ssrc & 0xFFFFFFFF,
        missing_seq & SEQ_MASK,
        group_index & 0xFFFF,
    )


def parse_nack(data: bytes) -> tuple[int, int, int]:
    if len(data) != NACK_LEN or data[:4] != NACK_MAGIC:
        raise ValueError("not a NACK datagram")
    _, ssrc, missing_seq, group_index = struct.unpack("!4sIHH", data)
    return ssrc, missing_seq, group_index


def seq_add(seq: int, delta: int) -> int:
    return (seq + delta) & SEQ_MASK


def seq_diff(a: int, b: int) -> int:
    """Signed forward distance from sequence number ``b`` to ``a``.

    Correct across the 16-bit wrap, e.g. seq_diff(2, 65534) == 4.
    """
    d = (a - b) & SEQ_MASK
    if d >= SEQ_MOD // 2:
        d -= SEQ_MOD
    return d


TS_MOD = 1 << 32
TS_MASK = TS_MOD - 1


def ts_add(ts: int, delta: int) -> int:
    return (ts + delta) & TS_MASK


def ts_diff(a: int, b: int) -> int:
    """Signed forward distance between two 32-bit RTP timestamps."""
    d = (a - b) & TS_MASK
    if d >= TS_MOD // 2:
        d -= TS_MOD
    return d


def group_index_of(seq: int, base_seq: int) -> int:
    """Zero-based group (block of GROUP_SIZE) containing ``seq``."""
    return seq_diff(seq, base_seq) // GROUP_SIZE


def group_base_seq(base_seq: int, group_index: int) -> int:
    return seq_add(base_seq, group_index * GROUP_SIZE)


def xor_payloads(payloads: list[bytes]) -> bytes:
    width = max((len(p) for p in payloads), default=0)
    out = bytearray(width)
    for p in payloads:
        for i, byte in enumerate(p):
            out[i] ^= byte
    return bytes(out)
