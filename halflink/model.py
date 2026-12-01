"""Core domain model for the slotted half-duplex shared-link quota simulation.

Timing conventions (all accounting in this package follows them)
-----------------------------------------------------------------
* Time is discrete: slots are indexed ``0, 1, 2, ...`` and are contiguous.
* The link is half duplex and slotted: exactly one frame occupies a slot.
  A frame is either a *data* frame (first send ``data_new`` or a
  retransmission ``data_retx`` of one message) or an *acknowledgment*
  frame (``ack``).  ``idle`` is only used by fixed-horizon runs that emit
  empty slots; the default work-driven scenario never idles.
* A frame outcome is either ``delivered`` (reached its peer and was
  accepted) or ``lost`` (dropped by the scripted channel).
* One ACK item exists per unique message that the receiver has accepted
  for the first time.  The ACK is retried in later ACK slots until one
  ACK frame is delivered; a delivered ACK marks the message end-to-end
  acknowledged at its sending group.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class FrameClass(str, Enum):
    """The kind of frame occupying a slot."""

    NEW = "data_new"
    RETX = "data_retx"
    ACK = "ack"
    IDLE = "idle"

    @property
    def is_data(self) -> bool:
        return self in (FrameClass.NEW, FrameClass.RETX)

    @property
    def quota_key(self) -> str:
        """Key used by the class quota scheduler: ``ack``/``retx``/``new``."""
        if self is FrameClass.NEW:
            return "new"
        if self is FrameClass.RETX:
            return "retx"
        if self is FrameClass.ACK:
            return "ack"
        return "idle"


class Outcome(str, Enum):
    DELIVERED = "delivered"
    LOST = "lost"
    NONE = ""


# Quota class ordering is the deterministic tie-break order (higher rank
# wins ties).  It is also the canonical order used for budget allocation.
QUOTA_CLASSES: tuple[str, ...] = ("ack", "retx", "new")
CLASS_TO_FRAME: dict[str, FrameClass] = {
    "ack": FrameClass.ACK,
    "retx": FrameClass.RETX,
    "new": FrameClass.NEW,
}
FRAME_TO_CLASS: dict[FrameClass, str] = {
    FrameClass.ACK: "ack",
    FrameClass.RETX: "retx",
    FrameClass.NEW: "new",
}


@dataclass(frozen=True)
class GroupSpec:
    """A terminal group sharing the link.

    ``messages`` new messages are injected at ``arrival_slot``
    (optionally staggered by ``arrival_step`` slots per sequence number).
    ``weight`` is the group's fairness weight for the per-group floor.
    """

    gid: str
    messages: int
    arrival_slot: int = 0
    arrival_step: int = 0
    weight: float = 1.0

    def arrival_of(self, seq: int) -> int:
        return self.arrival_slot + self.arrival_step * seq

    def to_dict(self) -> dict[str, Any]:
        return {
            "gid": self.gid,
            "messages": self.messages,
            "arrival_slot": self.arrival_slot,
            "arrival_step": self.arrival_step,
            "weight": self.weight,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "GroupSpec":
        return cls(
            gid=str(d["gid"]),
            messages=int(d["messages"]),
            arrival_slot=int(d.get("arrival_slot", 0)),
            arrival_step=int(d.get("arrival_step", 0)),
            weight=float(d.get("weight", 1.0)),
        )


@dataclass(frozen=True)
class LossWindow:
    """Scripted interval during which frames of ``kind`` are all lost.

    ``kind`` is ``"data"`` (both new and retx data frames) or ``"ack"``.
    Interval is half-open: slots ``[start, end)``.
    """

    kind: str
    start: int
    end: int

    def contains(self, slot: int) -> bool:
        return self.start <= slot < self.end

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "start": self.start, "end": self.end}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "LossWindow":
        return cls(kind=str(d["kind"]), start=int(d["start"]), end=int(d["end"]))


@dataclass(frozen=True)
class AckBurst:
    """Scripted recovery ACK burst.

    Starting at ``start``, the scheduler grants up to ``length``
    consecutive slots to the ACK class while the ACK queue is non-empty
    (the fixed event script that manufactures the post-recovery ACK
    burst after the ACK-loss blackout ends).
    """

    start: int
    length: int

    def active(self, slot: int) -> bool:
        return self.start <= slot < self.start + self.length

    def to_dict(self) -> dict[str, Any]:
        return {"start": self.start, "length": self.length}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "AckBurst":
        return cls(start=int(d["start"]), length=int(d["length"]))


@dataclass(frozen=True)
class EventScript:
    """The fixed, deterministic event script for one simulation run."""

    name: str
    groups: tuple[GroupSpec, ...]
    rto: int = 6
    max_slots: int = 400
    window: int = 12
    class_shares: dict[str, float] = field(
        default_factory=lambda: {"ack": 0.25, "retx": 0.35, "new": 0.40}
    )
    group_min_share: float = 1.0 / 3.0
    loss_windows: tuple[LossWindow, ...] = ()
    ack_burst: AckBurst | None = None
    description: str = ""

    def __post_init__(self) -> None:
        shares = dict(self.class_shares)
        missing = [c for c in QUOTA_CLASSES if c not in shares]
        if missing:
            raise ValueError(f"class_shares missing keys: {missing}")
        total = sum(shares[c] for c in QUOTA_CLASSES)
        if abs(total - 1.0) > 1e-9:
            raise ValueError(f"class_shares must sum to 1.0, got {total}")
        if not self.groups:
            raise ValueError("at least one group is required")
        gids = [g.gid for g in self.groups]
        if len(set(gids)) != len(gids):
            raise ValueError(f"duplicate group ids: {gids}")
        if self.rto < 1:
            raise ValueError("rto must be >= 1")
        if self.window < 1:
            raise ValueError("window must be >= 1")

    @property
    def group_ids(self) -> list[str]:
        return [g.gid for g in self.groups]

    @property
    def workload_messages(self) -> int:
        return sum(g.messages for g in self.groups)

    def ack_loss_at(self, slot: int) -> bool:
        return any(w.kind == "ack" and w.contains(slot) for w in self.loss_windows)

    def data_loss_at(self, slot: int) -> bool:
        return any(w.kind == "data" and w.contains(slot) for w in self.loss_windows)

    def burst_active(self, slot: int) -> bool:
        return self.ack_burst is not None and self.ack_burst.active(slot)

    def loss_reason(self, frame_class: FrameClass, slot: int) -> str:
        """Human-readable scripted loss reason for a frame at ``slot``."""
        if frame_class is FrameClass.ACK:
            for w in self.loss_windows:
                if w.kind == "ack" and w.contains(slot):
                    return f"script:ack_loss_window[{w.start},{w.end})"
        elif frame_class.is_data:
            for w in self.loss_windows:
                if w.kind == "data" and w.contains(slot):
                    return f"script:data_loss_window[{w.start},{w.end})"
        return ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "rto": self.rto,
            "max_slots": self.max_slots,
            "window": self.window,
            "group_min_share": self.group_min_share,
            "class_shares": {c: self.class_shares[c] for c in QUOTA_CLASSES},
            "groups": [g.to_dict() for g in self.groups],
            "loss_windows": [w.to_dict() for w in self.loss_windows],
            "ack_burst": self.ack_burst.to_dict() if self.ack_burst else None,
        }

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, indent=indent, sort_keys=False)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "EventScript":
        burst = d.get("ack_burst")
        return cls(
            name=str(d.get("name", "custom")),
            description=str(d.get("description", "")),
            groups=tuple(GroupSpec.from_dict(g) for g in d["groups"]),
            rto=int(d.get("rto", 6)),
            max_slots=int(d.get("max_slots", 400)),
            window=int(d.get("window", 12)),
            class_shares={c: float(d.get("class_shares", {}).get(c, default))
                          for c, default in zip(QUOTA_CLASSES, (0.25, 0.35, 0.40))},
            group_min_share=float(d.get("group_min_share", 1.0 / 3.0)),
            loss_windows=tuple(LossWindow.from_dict(w) for w in d.get("loss_windows", [])),
            ack_burst=AckBurst.from_dict(burst) if burst else None,
        )

    @classmethod
    def from_json(cls, text: str) -> "EventScript":
        return cls.from_dict(json.loads(text))


@dataclass
class Message:
    """Per-message sender state (one unique end-to-end message)."""

    msg_id: str
    gid: str
    seq: int
    arrival_slot: int
    status: str = "new"  # new | in_flight | acked
    send_count: int = 0
    first_sent_slot: int | None = None
    last_sent_slot: int | None = None
    rto_due: int | None = None
    first_rx_slot: int | None = None  # first successful reception at sink
    acked_slot: int | None = None     # slot whose ACK was delivered to sender

    @property
    def is_acked(self) -> bool:
        return self.status == "acked"


@dataclass
class AckItem:
    """One outstanding ACK frame chain for one unique message."""

    msg_id: str
    gid: str
    created_slot: int
    attempts: int = 0
    last_sent_slot: int | None = None
    delivered_slot: int | None = None


@dataclass(frozen=True)
class SlotRecord:
    """The immutable, pointwise record of one slot — the audit source of truth."""

    slot: int
    frame_class: str
    outcome: str
    gid: str | None
    msg_id: str | None
    attempt: int
    loss_reason: str = ""
    scheduler_reason: str = ""
    eligible_classes: tuple[str, ...] = ()
    eligible_data_groups: tuple[str, ...] = ()
    quota_remaining: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot": self.slot,
            "frame_class": self.frame_class,
            "outcome": self.outcome,
            "gid": self.gid,
            "msg_id": self.msg_id,
            "attempt": self.attempt,
            "loss_reason": self.loss_reason,
            "scheduler_reason": self.scheduler_reason,
            "eligible_classes": list(self.eligible_classes),
            "eligible_data_groups": list(self.eligible_data_groups),
            "quota_remaining": dict(self.quota_remaining),
        }


@dataclass
class RunResult:
    """Everything a run produced; ``slots`` is the raw trace."""

    script: EventScript
    scheduler_name: str
    slots: list[SlotRecord]
    messages: dict[str, Message]
    acks: dict[str, AckItem]
    completed: bool
    stop_reason: str

    @property
    def total_slots(self) -> int:
        return len(self.slots)
