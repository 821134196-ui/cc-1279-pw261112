"""Discrete-time slot engine for the half-duplex shared-link simulation.

The engine owns protocol state (messages, ACK chain) and the raw slot
trace; scheduling policy is injected.  All timing is deterministic and
driven by :class:`~halflink.model.EventScript` -- there is no randomness.
"""

from __future__ import annotations

from collections import deque
from typing import Callable

from .model import (
    AckItem,
    EventScript,
    FrameClass,
    Message,
    Outcome,
    RunResult,
    SlotRecord,
)
from .scheduler import Decision, QuotaScheduler, SchedContext, StrictRetxScheduler


class Simulator:
    """Run one script with one scheduler."""

    def __init__(self, script: EventScript, scheduler: object | None = None) -> None:
        self.script = script
        if scheduler is None:
            scheduler = QuotaScheduler(script)
        self.scheduler = scheduler
        self.scheduler_name = getattr(scheduler, "name", scheduler.__class__.__name__)

        self.messages: dict[str, Message] = {}
        self.acks: dict[str, AckItem] = {}
        # FIFO of ACK message ids awaiting (re)transmission.  The head item
        # is retried on every ACK slot until its frame is delivered.
        self.ack_queue: deque[str] = deque()
        self.slots: list[SlotRecord] = []

        self._load_workload()

    def _load_workload(self) -> None:
        for gspec in self.script.groups:
            for seq in range(gspec.messages):
                mid = f"{gspec.gid}-{seq:02d}"
                if mid in self.messages:
                    raise ValueError(f"duplicate message id {mid}")
                self.messages[mid] = Message(
                    msg_id=mid,
                    gid=gspec.gid,
                    seq=seq,
                    arrival_slot=gspec.arrival_of(seq),
                )

    # -- queue snapshots ---------------------------------------------------
    def _build_context(self, slot: int) -> SchedContext:
        new_by_group: dict[str, list[Message]] = {g: [] for g in self.script.group_ids}
        retx_by_group: dict[str, list[Message]] = {g: [] for g in self.script.group_ids}

        for msg in self.messages.values():
            if msg.status == "new" and msg.arrival_slot <= slot:
                new_by_group[msg.gid].append(msg)
            elif (
                msg.status == "in_flight"
                and msg.rto_due is not None
                and slot >= msg.rto_due
            ):
                retx_by_group[msg.gid].append(msg)

        # Deterministic queue ordering: sequence for new; RTO due then
        # last send then id for retransmissions.
        for gid in self.script.group_ids:
            new_by_group[gid].sort(key=lambda m: (m.seq, m.msg_id))
            retx_by_group[gid].sort(key=lambda m: (m.rto_due or 0, m.last_sent_slot or 0, m.seq))

        ack_head = self.acks[self.ack_queue[0]] if self.ack_queue else None
        return SchedContext(
            slot=slot,
            group_ids=list(self.script.group_ids),
            ack_head=ack_head,
            new_by_group=new_by_group,
            retx_by_group=retx_by_group,
        )

    def _all_acked(self) -> bool:
        return all(m.is_acked for m in self.messages.values())

    # -- one slot ----------------------------------------------------------
    def _execute(self, slot: int, decision: Decision) -> SlotRecord:
        fc = decision.frame_class
        outcome = Outcome.NONE.value
        loss_reason = ""
        attempt = 0

        if fc is FrameClass.IDLE:
            outcome = Outcome.NONE.value
            return SlotRecord(
                slot=slot,
                frame_class=fc.value,
                outcome=outcome,
                gid=None,
                msg_id=None,
                attempt=0,
                scheduler_reason=decision.reason,
                eligible_classes=decision.eligible_classes,
                eligible_data_groups=decision.eligible_data_groups,
                quota_remaining=dict(decision.quota_remaining),
            )

        is_loss = (
            self.script.ack_loss_at(slot)
            if fc is FrameClass.ACK
            else self.script.data_loss_at(slot)
        )
        loss_reason = self.script.loss_reason(fc, slot) if is_loss else ""
        outcome = Outcome.LOST.value if is_loss else Outcome.DELIVERED.value

        if fc is FrameClass.NEW:
            msg = self.messages[decision.msg_id]  # type: ignore[arg-type]
            msg.status = "in_flight"
            msg.send_count += 1
            msg.first_sent_slot = slot
            msg.last_sent_slot = slot
            msg.rto_due = slot + self.script.rto
            attempt = msg.send_count
            if outcome == Outcome.DELIVERED.value and msg.first_rx_slot is None:
                self._accept_data_at_receiver(msg, slot)

        elif fc is FrameClass.RETX:
            msg = self.messages[decision.msg_id]  # type: ignore[arg-type]
            msg.send_count += 1
            msg.last_sent_slot = slot
            msg.rto_due = slot + self.script.rto
            attempt = msg.send_count
            if outcome == Outcome.DELIVERED.value and msg.first_rx_slot is None:
                # A retransmission of a message the receiver has never
                # accepted (e.g. its first copy was scripted-lost).
                self._accept_data_at_receiver(msg, slot)
            # Duplicate delivery of an already-accepted message creates no
            # new ACK: exactly one ACK chain exists per unique message.

        elif fc is FrameClass.ACK:
            item = self.acks[decision.msg_id]  # type: ignore[arg-type]
            # The scheduler only ever sends the queue head; verify it.
            if not self.ack_queue or self.ack_queue[0] != item.msg_id:
                raise RuntimeError(
                    f"ACK for {item.msg_id} selected but it is not the queue head"
                )
            item.attempts += 1
            item.last_sent_slot = slot
            attempt = item.attempts
            if outcome == Outcome.DELIVERED.value:
                item.delivered_slot = slot
                self.ack_queue.popleft()
                msg = self.messages[item.msg_id]
                msg.status = "acked"
                msg.acked_slot = slot
                msg.rto_due = None

        return SlotRecord(
            slot=slot,
            frame_class=fc.value,
            outcome=outcome,
            gid=decision.gid,
            msg_id=decision.msg_id,
            attempt=attempt,
            loss_reason=loss_reason,
            scheduler_reason=decision.reason,
            eligible_classes=decision.eligible_classes,
            eligible_data_groups=decision.eligible_data_groups,
            quota_remaining=dict(decision.quota_remaining),
        )

    def _accept_data_at_receiver(self, msg: Message, slot: int) -> None:
        """First successful data reception: register delivery and enqueue ACK."""
        msg.first_rx_slot = slot
        item = AckItem(msg_id=msg.msg_id, gid=msg.gid, created_slot=slot)
        self.acks[msg.msg_id] = item
        self.ack_queue.append(msg.msg_id)

    # -- run loop ----------------------------------------------------------
    def run(self) -> RunResult:
        for slot in range(self.script.max_slots):
            ctx = self._build_context(slot)
            forced = "ack" if (
                self.script.burst_active(slot) and self.ack_queue
            ) else None
            decision = self.scheduler.dispatch(ctx, slot, forced=forced)
            record = self._execute(slot, decision)
            self.slots.append(record)

            if self._all_acked():
                return RunResult(
                    script=self.script,
                    scheduler_name=self.scheduler_name,
                    slots=list(self.slots),
                    messages=dict(self.messages),
                    acks=dict(self.acks),
                    completed=True,
                    stop_reason="all_messages_acked",
                )

        return RunResult(
            script=self.script,
            scheduler_name=self.scheduler_name,
            slots=list(self.slots),
            messages=dict(self.messages),
            acks=dict(self.acks),
            completed=False,
            stop_reason=f"max_slots_{self.script.max_slots}_reached",
        )


def run_script(
    script: EventScript,
    scheduler_factory: Callable[[EventScript], object] | None = None,
) -> RunResult:
    """Convenience entry point; defaults to :class:`QuotaScheduler`."""
    if scheduler_factory is None:
        scheduler = QuotaScheduler(script)
    else:
        scheduler = scheduler_factory(script)
    return Simulator(script, scheduler).run()


def run_quota(script: EventScript) -> RunResult:
    return run_script(script, QuotaScheduler)


def run_naive(script: EventScript) -> RunResult:
    return run_script(script, StrictRetxScheduler)
