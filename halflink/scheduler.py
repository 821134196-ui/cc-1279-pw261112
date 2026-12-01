"""Schedulers for the shared half-duplex link.

Two policies are provided:

* :class:`QuotaScheduler` -- the deliverable policy.  It allocates slots
  among the three traffic classes (``ack`` / ``retx`` / ``new``) with a
  fixed-window quota whose targets come from ``class_shares`` (largest
  remainder so the per-window budgets sum exactly to the window length).
  Unused quota of an idle class is automatically redistributed because
  each slot is assigned to the eligible class with the largest remaining
  quota.  Within the data classes a least-recently-served round robin over
  groups enforces the per-group minimum available frequency: a group with
  pending data work is served in strict turn among the active groups, so a
  retransmission storm from one heavy group cannot starve the others.

* :class:`StrictRetxScheduler` -- the naive baseline: absolute priority to
  due retransmissions, then ACKs, then new data, with FIFO inside each
  class and no per-group fairness.  It reproduces the crowding-out
  pathology described in the task during a continuous ACK-loss episode.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from .model import (
    CLASS_TO_FRAME,
    QUOTA_CLASSES,
    AckItem,
    EventScript,
    FrameClass,
    Message,
)


@dataclass
class SchedContext:
    """Immutable-ish snapshot of the queues at the start of a slot."""

    slot: int
    group_ids: list[str]
    ack_head: AckItem | None
    new_by_group: dict[str, list[Message]]
    retx_by_group: dict[str, list[Message]]

    def eligible_classes(self) -> tuple[str, ...]:
        elig: list[str] = []
        if self.ack_head is not None:
            elig.append("ack")
        if any(msgs for msgs in self.retx_by_group.values()):
            elig.append("retx")
        if any(msgs for msgs in self.new_by_group.values()):
            elig.append("new")
        return tuple(elig)

    def eligible_data_groups(self) -> tuple[str, ...]:
        groups: list[str] = []
        for gid in self.group_ids:
            if self.new_by_group.get(gid) or self.retx_by_group.get(gid):
                groups.append(gid)
        return tuple(groups)


@dataclass(frozen=True)
class Decision:
    frame_class: FrameClass
    gid: str | None
    msg_id: str | None
    reason: str
    eligible_classes: tuple[str, ...] = ()
    eligible_data_groups: tuple[str, ...] = ()
    quota_remaining: dict[str, int] = field(default_factory=dict)
    forced: bool = False


class QuotaScheduler:
    """Fixed-window class quota + LRU round-robin per-group floor."""

    name = "quota"

    def __init__(self, script: EventScript) -> None:
        self.script = script
        self.shares: dict[str, float] = {c: float(script.class_shares[c]) for c in QUOTA_CLASSES}
        self.window = int(script.window)
        self.group_order: list[str] = list(script.group_ids)
        self.group_weight: dict[str, float] = {
            g.gid: float(g.weight) for g in script.groups
        }
        self.win_start = 0
        self.budget: dict[str, int] = {c: 0 for c in QUOTA_CLASSES}
        self.used: dict[str, int] = {c: 0 for c in QUOTA_CLASSES}
        # Last slot in which each group received a DATA slot (new or retx).
        self.last_data_slot: dict[str, int | None] = {g: None for g in self.group_order}
        self._start_window(0)

    # -- quota window bookkeeping -----------------------------------------
    def _start_window(self, win_start: int) -> None:
        self.win_start = win_start
        self.used = {c: 0 for c in QUOTA_CLASSES}
        raw = {c: self.window * self.shares[c] for c in QUOTA_CLASSES}
        budget = {c: int(math.floor(raw[c])) for c in QUOTA_CLASSES}
        remaining_seats = self.window - sum(budget.values())
        # Largest-remainder allocation; ties broken by canonical class order.
        ranked = sorted(
            QUOTA_CLASSES,
            key=lambda c: (-(raw[c] - math.floor(raw[c])), QUOTA_CLASSES.index(c)),
        )
        for c in ranked[:remaining_seats]:
            budget[c] += 1
        self.budget = budget

    def _maybe_roll_window(self, slot: int) -> None:
        win_start = (slot // self.window) * self.window
        if win_start != self.win_start:
            self._start_window(win_start)

    def remaining(self) -> dict[str, int]:
        return {c: self.budget[c] - self.used[c] for c in QUOTA_CLASSES}

    def remaining_snapshot(self) -> dict[str, int]:
        return dict(self.remaining())

    # -- group floor selector ---------------------------------------------
    def _pick_group_lru(self, active: list[str], slot: int) -> str:
        """Pick the least-recently-served active group (strict turn order).

        Never-served groups have timestamp ``None`` and come first; ties
        are broken by the script's group order.  With ``m`` continuously
        active groups this cycles through them exactly once every ``m``
        data slots, giving each group the guaranteed minimum frequency.
        """
        order_index = {g: i for i, g in enumerate(self.group_order)}

        def key(gid: str) -> tuple[int, int, int]:
            last = self.last_data_slot.get(gid)
            if last is None:
                return (0, -1, order_index[gid])
            return (1, last, order_index[gid])

        chosen = min(active, key=key)
        self.last_data_slot[chosen] = slot
        return chosen

    # -- main entry --------------------------------------------------------
    def dispatch(self, ctx: SchedContext, slot: int, forced: str | None = None) -> Decision:
        self._maybe_roll_window(slot)
        elig = ctx.eligible_classes()
        elig_groups = ctx.eligible_data_groups()

        if forced is not None:
            cls = forced
            if cls not in QUOTA_CLASSES:
                raise ValueError(f"unknown forced quota class: {forced!r}")
            self.used[cls] += 1
            decision = self._build_item_decision(
                ctx, cls, slot, reason=f"script-event:forced-{cls}-burst", forced=True
            )
            decision = self._attach(decision, elig, elig_groups)
            return decision

        if not elig:
            # The engine only calls dispatch when there is work; keep a
            # safe explicit idle decision otherwise.
            return Decision(
                frame_class=FrameClass.IDLE, gid=None, msg_id=None,
                reason="no-work", eligible_classes=elig,
                eligible_data_groups=elig_groups, quota_remaining=self.remaining(),
            )

        # Largest remaining quota wins; ties prefer ack > retx > new.
        rem = self.remaining()
        cls = max(elig, key=lambda c: (rem[c], -QUOTA_CLASSES.index(c)))
        self.used[cls] += 1
        decision = self._build_item_decision(
            ctx, cls, slot, reason=f"quota:class-{cls}(remaining={rem[cls]})"
        )
        return self._attach(decision, elig, elig_groups)

    def _attach(
        self,
        d: Decision,
        elig: tuple[str, ...],
        elig_groups: tuple[str, ...],
    ) -> Decision:
        return Decision(
            frame_class=d.frame_class,
            gid=d.gid,
            msg_id=d.msg_id,
            reason=d.reason,
            eligible_classes=elig,
            eligible_data_groups=elig_groups,
            quota_remaining=self.remaining(),
            forced=d.forced,
        )

    def _build_item_decision(
        self,
        ctx: SchedContext,
        cls: str,
        slot: int,
        reason: str,
        forced: bool = False,
    ) -> Decision:
        frame = CLASS_TO_FRAME[cls]
        if cls == "ack":
            if ctx.ack_head is None:
                raise RuntimeError("ACK class selected but ACK queue is empty")
            item = ctx.ack_head
            return Decision(
                frame_class=frame, gid=item.gid, msg_id=item.msg_id,
                reason=reason + ";fifo-ack-head", forced=forced,
            )

        queues = ctx.new_by_group if cls == "new" else ctx.retx_by_group
        active = [g for g in self.group_order if queues.get(g)]
        if not active:
            raise RuntimeError(f"{cls} class selected but no group has {cls} work")
        gid = self._pick_group_lru(active, slot)
        msg = queues[gid][0]
        kind = "new-message" if cls == "new" else "due-retransmission"
        return Decision(
            frame_class=frame, gid=gid, msg_id=msg.msg_id,
            reason=f"{reason};group-rr-floor->{gid}({kind})", forced=forced,
        )


class StrictRetxScheduler:
    """Naive baseline: strict class priority with no group fairness."""

    name = "naive-strict-retx"
    # Retransmissions always first; then ACKs (they release senders);
    # brand-new data only gets leftover slots.
    PRIORITY: tuple[str, ...] = ("retx", "ack", "new")

    def __init__(self, script: EventScript) -> None:
        self.script = script

    def dispatch(self, ctx: SchedContext, slot: int, forced: str | None = None) -> Decision:
        elig = ctx.eligible_classes()
        elig_groups = ctx.eligible_data_groups()

        if forced is not None:
            cls = forced
            reason = f"script-event:forced-{cls}-burst(naive)"
        else:
            cls = next((c for c in self.PRIORITY if c in elig), None)
            if cls is None:
                return Decision(
                    frame_class=FrameClass.IDLE, gid=None, msg_id=None,
                    reason="no-work", eligible_classes=elig,
                    eligible_data_groups=elig_groups,
                )
            reason = f"naive:priority-{cls}"

        if cls == "ack":
            assert ctx.ack_head is not None
            item = ctx.ack_head
            return Decision(
                frame_class=FrameClass.ACK, gid=item.gid, msg_id=item.msg_id,
                reason=reason + ";fifo-ack-head",
                eligible_classes=elig, eligible_data_groups=elig_groups,
                forced=forced is not None,
            )

        queues = ctx.new_by_group if cls == "new" else ctx.retx_by_group
        # No per-group fairness: deterministic global FIFO by (group order,
        # queue order).  Queue lists are already ordered by the engine.
        for gid in self.script.group_ids:
            msgs = queues.get(gid)
            if msgs:
                msg = msgs[0]
                return Decision(
                    frame_class=CLASS_TO_FRAME[cls], gid=gid, msg_id=msg.msg_id,
                    reason=f"{reason};global-fifo->{gid}",
                    eligible_classes=elig, eligible_data_groups=elig_groups,
                    forced=forced is not None,
                )
        raise RuntimeError(f"{cls} selected but no queued item")
