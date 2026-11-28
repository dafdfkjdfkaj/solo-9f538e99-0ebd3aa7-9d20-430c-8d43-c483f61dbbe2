"""Request models for the encoder-switch (source handover) trial.

Two local senders (old encoder / new encoder) feed one forwarding proxy over
real UDP. Each sender owns its own UDP ports, SSRC, starting sequence number
and timestamp; the proxy rewrites the new encoder's RTP headers so the
monitoring receiver keeps one continuous RTP session on the old SSRC.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

from .rtp import SEQ_MASK, TS_MASK

GROUP_SIZE = 4
NUM_GROUPS = 2  # group 0 = old encoder, group 1 = new encoder


class OldGroupFault(BaseModel):
    """Optional single fault applied by the proxy to the old group."""

    drop_offset: int | None = Field(
        None,
        ge=0,
        le=GROUP_SIZE - 1,
        description="Offset (0-3) of the one old-group original the proxy "
        "drops, e.g. 3 reproduces the old-encoder last-packet-loss case.",
    )
    delay_ms: int = Field(
        0,
        ge=0,
        le=10_000,
        description="Extra one-way delay for the faulted original, in ms.",
    )


class SenderConfig(BaseModel):
    ssrc: int = Field(..., ge=0, le=0xFFFFFFFF)
    start_seq: int = Field(..., ge=0, le=SEQ_MASK)
    start_timestamp: int = Field(..., ge=0, le=TS_MASK)
    media_port: int | None = Field(
        None,
        ge=1,
        le=65535,
        description="Fixed media source port; null lets the OS allocate one.",
    )
    feedback_port: int | None = Field(
        None,
        ge=1,
        le=65535,
        description="Fixed NACK listener port; null for an ephemeral port.",
    )

    @field_validator("media_port", "feedback_port")
    @classmethod
    def _no_zero_port(cls, v: int | None) -> int | None:
        if v == 0:
            return None
        return v


class SwitchRequest(BaseModel):
    old_sender: SenderConfig
    new_sender: SenderConfig
    old_group_fault: OldGroupFault = Field(default_factory=OldGroupFault)
    new_group_fault: OldGroupFault | None = Field(
        None,
        description="Optional single fault on the new group (applied after "
        "the header rewrite). Null means the new group is fault-free.",
    )

    original_interval_ms: int = Field(
        20,
        ge=1,
        le=1000,
        description="Pacing interval: one packet every 20 ms by default.",
    )
    timestamp_step: int = Field(
        320,
        ge=1,
        le=TS_MASK,
        description="RTP timestamp increment per packet (320 = 20 ms of a "
        "16 kHz clock); the new group continues with this same step.",
    )
    feedback_one_way_ms: int = Field(20, ge=0, le=1000)
    repair_one_way_ms: int = Field(20, ge=0, le=1000)
    group_deadline_ms: int = Field(150, ge=1, le=10_000)
    last_packet_detect_ms: int = Field(
        30, ge=1, le=1000
    )

    old_answer_after_switch_ms: int = Field(
        ...,
        ge=0,
        le=10_000,
        description="How long after the new group's planned first packet the "
        "old encoder still answers NACKs; when the window ends it stops "
        "answering (already-sent repairs may still arrive).",
    )
    proxy_retain_bytes: int = Field(
        ...,
        ge=0,
        le=10_000,
        description="Maximum bytes of old-group payload the proxy may keep "
        "for post-switch retransmission answers.",
    )

    repair_mode: Literal["nack"] = Field(
        "nack",
        description="The switch trial only exercises NACK retransmission.",
    )

    @field_validator("old_sender", "new_sender")
    @classmethod
    def _ports_distinct_within_sender(cls, v: SenderConfig) -> SenderConfig:
        if (
            v.media_port is not None
            and v.feedback_port is not None
            and v.media_port == v.feedback_port
        ):
            raise ValueError("media_port and feedback_port must differ")
        return v

    def model_post_init(self, __context) -> None:  # noqa: D401
        if (
            self.old_sender.media_port is not None
            and self.new_sender.media_port is not None
            and self.old_sender.media_port == self.new_sender.media_port
        ):
            raise ValueError("the two senders must use distinct media ports")
        if (
            self.old_sender.feedback_port is not None
            and self.new_sender.feedback_port is not None
            and self.old_sender.feedback_port == self.new_sender.feedback_port
        ):
            raise ValueError("the two senders must use distinct feedback ports")
