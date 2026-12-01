"""Pointwise accounting and independent audit.

The auditor works from the raw :class:`~halflink.model.SlotRecord` trace
(the source of truth) and reconstructs, without trusting engine state:

1. **End-to-end delivery** -- unique messages whose data reached the sink
   and whose ACK frame was delivered back to the sending group.
2. **Actual slots** -- the slot ledger: contiguity and the exact
   ``frame class x outcome`` partition.
3. **Duplicate transmissions** -- every data send after a message's first
   send is a duplicate frame (retransmission); ACK attempts beyond the
   successful one are duplicate ACK sends as well.

It then cross-checks the reconstruction against the engine's mutable state
and runs conservation / timing / scheduler-rule / fixed-script burst
checks.  Every check is a structured :class:`Check` so the CLI and tests
can assert on them.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import (
    QUOTA_CLASSES,
    EventScript,
    FrameClass,
    Outcome,
    RunResult,
    SlotRecord,
)
from .scheduler import QuotaScheduler


# ---------------------------------------------------------------------------
# Trace reconstruction
# ---------------------------------------------------------------------------

@dataclass
class MessageLedger:
    msg_id: str
    gid: str
    data_slots: list[SlotRecord] = field(default_factory=list)
    ack_slots: list[SlotRecord] = field(default_factory=list)

    @property
    def data_sends(self) -> int:
        return len(self.data_slots)

    @property
    def first_send_slot(self) -> int | None:
        return self.data_slots[0].slot if self.data_slots else None

    @property
    def first_data_delivered_slot(self) -> int | None:
        for r in self.data_slots:
            if r.outcome == Outcome.DELIVERED.value:
                return r.slot
        return None

    @property
    def delivered_data_count(self) -> int:
        return sum(1 for r in self.data_slots if r.outcome == Outcome.DELIVERED.value)

    @property
    def ack_delivered_slot(self) -> int | None:
        for r in self.ack_slots:
            if r.outcome == Outcome.DELIVERED.value:
                return r.slot
        return None

    @property
    def ack_attempts(self) -> int:
        return len(self.ack_slots)

    @property
    def duplicate_data_sends(self) -> int:
        # Every data frame after the unique first send is a repeat.
        return max(0, self.data_sends - 1)

    @property
    def duplicate_ack_sends(self) -> int:
        # One ACK chain ends with exactly one successful attempt; all
        # earlier attempts are repeated ACK transmissions.
        if self.ack_delivered_slot is None:
            return max(0, self.ack_attempts - 1) if self.ack_attempts else 0
        return max(0, self.ack_attempts - 1)


@dataclass
class TraceLedger:
    slots: list[SlotRecord]
    messages: dict[str, MessageLedger]
    class_counts: dict[str, int]
    outcome_counts: dict[str, int]
    class_outcome: dict[tuple[str, str], int]
    receiver_seen_order: list[str]

    @property
    def total_slots(self) -> int:
        return len(self.slots)

    @property
    def new_slots(self) -> int:
        return self.class_counts.get(FrameClass.NEW.value, 0)

    @property
    def retx_slots(self) -> int:
        return self.class_counts.get(FrameClass.RETX.value, 0)

    @property
    def ack_slots(self) -> int:
        return self.class_counts.get(FrameClass.ACK.value, 0)

    @property
    def idle_slots(self) -> int:
        return self.class_counts.get(FrameClass.IDLE.value, 0)

    @property
    def delivered_frames(self) -> int:
        return self.outcome_counts.get(Outcome.DELIVERED.value, 0)

    @property
    def lost_frames(self) -> int:
        return self.outcome_counts.get(Outcome.LOST.value, 0)

    @property
    def receiver_delivered(self) -> set[str]:
        """Unique messages with at least one successfully delivered data frame."""
        return {
            m.msg_id for m in self.messages.values()
            if m.first_data_delivered_slot is not None
        }

    @property
    def e2e_acked(self) -> set[str]:
        """Unique messages whose ACK was delivered (end-to-end reliable delivery)."""
        return {m.msg_id for m in self.messages.values() if m.ack_delivered_slot is not None}

    @property
    def duplicate_data_frames(self) -> int:
        return sum(m.duplicate_data_sends for m in self.messages.values())

    @property
    def duplicate_ack_frames(self) -> int:
        return sum(m.duplicate_ack_sends for m in self.messages.values())

    def group_table(self, group_ids: list[str]) -> dict[str, dict[str, int]]:
        group_table: dict[str, dict[str, int]] = {
            g: {
                "workload": 0,
                "new_slots": 0,
                "retx_slots": 0,
                "ack_slots": 0,
                "data_slots": 0,
                "data_delivered_slots": 0,
                "data_lost_slots": 0,
                "ack_delivered_slots": 0,
                "ack_lost_slots": 0,
                "receiver_delivered": 0,
                "e2e_acked": 0,
                "duplicate_data_sends": 0,
                "duplicate_data_at_sink": 0,
                "retx_rescue_first_rx": 0,
                "lost_retx": 0,
                "ack_attempts": 0,
                "duplicate_ack_sends": 0,
            }
            for g in group_ids
        }
        for mid, ml in self.messages.items():
            g = ml.gid
            if g not in group_table:
                # Message from a group absent from the script summary; still
                # counted in the global totals, just not per script group.
                continue
            row = group_table[g]
            row["new_slots"] += sum(1 for r in ml.data_slots if r.frame_class == FrameClass.NEW.value)
            row["retx_slots"] += sum(1 for r in ml.data_slots if r.frame_class == FrameClass.RETX.value)
            row["ack_slots"] += ml.ack_attempts
            row["data_slots"] += ml.data_sends
            row["data_delivered_slots"] += ml.delivered_data_count
            row["data_lost_slots"] += sum(
                1 for r in ml.data_slots if r.outcome == Outcome.LOST.value
            )
            row["ack_delivered_slots"] += sum(
                1 for r in ml.ack_slots if r.outcome == Outcome.DELIVERED.value
            )
            row["ack_lost_slots"] += sum(
                1 for r in ml.ack_slots if r.outcome == Outcome.LOST.value
            )
            row["receiver_delivered"] += 1 if ml.first_data_delivered_slot is not None else 0
            row["e2e_acked"] += 1 if ml.ack_delivered_slot is not None else 0
            row["duplicate_data_sends"] += ml.duplicate_data_sends
            row["ack_attempts"] += ml.ack_attempts
            row["duplicate_ack_sends"] += ml.duplicate_ack_sends
        # Duplicate receptions at the sink: delivered data frames arriving
        # for a message the receiver had already accepted.
        seen: set[str] = set()
        for r in self.slots:
            if r.frame_class in (FrameClass.NEW.value, FrameClass.RETX.value) \
                    and r.outcome == Outcome.DELIVERED.value and r.msg_id:
                if r.msg_id in seen:
                    row = group_table.get(r.gid) if r.gid else None
                    if row is not None:
                        row["duplicate_data_at_sink"] += 1
                else:
                    seen.add(r.msg_id)
                    if r.frame_class == FrameClass.RETX.value and r.gid in group_table:
                        # The first copy was lost; this retransmission is the
                        # frame that actually delivered the message to the sink.
                        group_table[r.gid]["retx_rescue_first_rx"] += 1
            if r.frame_class == FrameClass.RETX.value and r.outcome == Outcome.LOST.value \
                    and r.gid in group_table:
                group_table[r.gid]["lost_retx"] += 1
        return group_table


def reconstruct_trace(slots: list[SlotRecord]) -> TraceLedger:
    """Build the independent ledger purely from slot records."""
    messages: dict[str, MessageLedger] = {}
    class_counts: dict[str, int] = {}
    outcome_counts: dict[str, int] = {}
    class_outcome: dict[tuple[str, str], int] = {}
    receiver_seen_order: list[str] = []
    rx_seen: set[str] = set()

    for r in slots:
        class_counts[r.frame_class] = class_counts.get(r.frame_class, 0) + 1
        if r.outcome:
            outcome_counts[r.outcome] = outcome_counts.get(r.outcome, 0) + 1
        key = (r.frame_class, r.outcome or "none")
        class_outcome[key] = class_outcome.get(key, 0) + 1

        if r.msg_id is None:
            continue
        ml = messages.setdefault(r.msg_id, MessageLedger(msg_id=r.msg_id, gid=r.gid or "?"))
        if r.frame_class in (FrameClass.NEW.value, FrameClass.RETX.value):
            ml.data_slots.append(r)
            if r.outcome == Outcome.DELIVERED.value and r.msg_id not in rx_seen:
                rx_seen.add(r.msg_id)
                receiver_seen_order.append(r.msg_id)
        elif r.frame_class == FrameClass.ACK.value:
            ml.ack_slots.append(r)

    return TraceLedger(
        slots=list(slots),
        messages=messages,
        class_counts=class_counts,
        outcome_counts=outcome_counts,
        class_outcome=class_outcome,
        receiver_seen_order=receiver_seen_order,
    )


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

@dataclass
class Check:
    check_id: str
    title: str
    ok: bool
    detail: str
    expected: Any = None
    actual: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.check_id,
            "title": self.title,
            "ok": self.ok,
            "detail": self.detail,
            "expected": self.expected,
            "actual": self.actual,
        }


@dataclass
class AuditReport:
    scheduler_name: str
    completed: bool
    stop_reason: str
    ledger: TraceLedger
    group_table: dict[str, dict[str, int]]
    checks: list[Check] = field(default_factory=list)
    burst: dict[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(c.ok for c in self.checks)

    @property
    def failed_checks(self) -> list[Check]:
        return [c for c in self.checks if not c.ok]

    def to_dict(self) -> dict[str, Any]:
        return {
            "scheduler": self.scheduler_name,
            "completed": self.completed,
            "stop_reason": self.stop_reason,
            "passed": self.passed,
            "checks": [c.to_dict() for c in self.checks],
            "burst": self.burst,
            "totals": totals_dict(self.ledger, self.group_table),
            "groups": self.group_table,
        }


def _budget_from_shares(script: EventScript) -> dict[str, int]:
    """Re-derive the per-window largest-remainder quota budgets."""
    w = script.window
    raw = {c: w * script.class_shares[c] for c in QUOTA_CLASSES}
    budget = {c: int(raw[c] // 1) for c in QUOTA_CLASSES}
    seats = w - sum(budget.values())
    ranked = sorted(
        QUOTA_CLASSES,
        key=lambda c: (-(raw[c] - int(raw[c] // 1)), QUOTA_CLASSES.index(c)),
    )
    for c in ranked[:seats]:
        budget[c] += 1
    return budget


def audit_run(result: RunResult, *, verify_policy: bool = True) -> AuditReport:
    """Run all identity + scenario checks for a :class:`RunResult`."""
    script = result.script
    ledger = reconstruct_trace(result.slots)
    group_table = ledger.group_table(script.group_ids)
    # Workload counts per group come from the script (not the engine).
    for gspec in script.groups:
        group_table[gspec.gid]["workload"] = gspec.messages

    checks: list[Check] = []
    add = lambda cid, title, ok, detail, expected=None, actual=None: checks.append(
        Check(cid, title, bool(ok), detail, expected, actual)
    )

    # -- 1. slot contiguity and ledger partition --------------------------
    contiguous = all(r.slot == i for i, r in enumerate(result.slots))
    add(
        "slots_contiguous", "时隙编号连续且从 0 开始",
        contiguous,
        f"trace has {len(result.slots)} records; slot indices "
        f"{'match 0..N-1' if contiguous else 'have gaps/duplicates'}",
        expected=len(result.slots), actual=[r.slot for r in result.slots][:5],
    )

    cat_sum = sum(ledger.class_counts.values())
    add(
        "slot_category_sum", "各类时隙计数之和等于实际时隙总数",
        cat_sum == ledger.total_slots,
        f"new={ledger.new_slots} retx={ledger.retx_slots} ack={ledger.ack_slots} "
        f"idle={ledger.idle_slots}; sum={cat_sum} vs total={ledger.total_slots}",
        expected=ledger.total_slots, actual=cat_sum,
    )

    outcome_sum = sum(ledger.outcome_counts.values())
    non_idle = ledger.new_slots + ledger.retx_slots + ledger.ack_slots
    add(
        "frame_outcome_sum", "每帧 outcome 可分且 delivered+lost=发送帧数",
        outcome_sum == non_idle,
        f"delivered={ledger.delivered_frames} lost={ledger.lost_frames} "
        f"sum={outcome_sum}; non-idle slots={non_idle}",
        expected=non_idle, actual=outcome_sum,
    )

    # -- 2. every trace row references valid script entities ---------------
    valid_gids = set(script.group_ids)
    bad_refs = [
        r.slot for r in result.slots
        if r.msg_id is not None and (
            r.gid not in valid_gids
            or not r.msg_id.startswith(f"{r.gid}-")
            or r.msg_id not in result.messages
        )
    ]
    add(
        "frame_references_valid", "每个帧都引用脚本内的组与消息",
        not bad_refs,
        "all frame references resolve" if not bad_refs else f"bad refs at slots {bad_refs[:10]}",
        expected=0, actual=len(bad_refs),
    )

    # -- 3. pointwise attempt numbering and state cross-check --------------
    attempt_ok = True
    attempt_detail = []
    for mid, ml in ledger.messages.items():
        data_attempts = [r.attempt for r in ml.data_slots]
        if data_attempts != list(range(1, len(data_attempts) + 1)):
            attempt_ok = False
            attempt_detail.append(f"{mid} data attempts {data_attempts}")
        ack_attempts = [r.attempt for r in ml.ack_slots]
        if ack_attempts != list(range(1, len(ack_attempts) + 1)):
            attempt_ok = False
            attempt_detail.append(f"{mid} ack attempts {ack_attempts}")
        state_msg = result.messages.get(mid)
        if state_msg is not None and state_msg.send_count != ml.data_sends:
            attempt_ok = False
            attempt_detail.append(
                f"{mid} state send_count={state_msg.send_count} vs trace={ml.data_sends}"
            )
    add(
        "attempt_numbering_and_state",
        "帧序号逐点连续且与引擎状态的发送计数一致",
        attempt_ok,
        "all per-message attempt sequences are 1..k and match state"
        if attempt_ok else "; ".join(attempt_detail[:5]),
        expected="attempts 1..k per message",
        actual="ok" if attempt_ok else attempt_detail[:5],
    )

    # -- 4. first send is exactly one data_new per message -----------------
    new_rules_ok = True
    problems: list[str] = []
    for mid, ml in ledger.messages.items():
        classes = [r.frame_class for r in ml.data_slots]
        if classes and classes[0] != FrameClass.NEW.value:
            new_rules_ok = False
            problems.append(f"{mid} first data slot is {classes[0]}")
        if classes.count(FrameClass.NEW.value) > 1:
            new_rules_ok = False
            problems.append(f"{mid} has {classes.count(FrameClass.NEW.value)} data_new slots")
        for r in ml.data_slots:
            if r.frame_class == FrameClass.NEW.value and r.attempt != 1:
                new_rules_ok = False
                problems.append(f"{mid} data_new attempt={r.attempt}")
    add(
        "new_once_rule", "每条消息恰好首次发送一次(data_new, attempt=1)",
        new_rules_ok,
        "one first-send per traced message" if new_rules_ok else "; ".join(problems[:5]),
        expected="exactly one data_new per message", actual=f"new_slots={ledger.new_slots}",
    )

    # -- 5. RTO spacing discipline -----------------------------------------
    rto_bad: list[str] = []
    for mid, ml in ledger.messages.items():
        send_slots = [r.slot for r in ml.data_slots]
        for prev, cur in zip(send_slots, send_slots[1:]):
            if cur - prev < script.rto:
                rto_bad.append(f"{mid}: {prev}->{cur} gap {cur - prev} < rto {script.rto}")
    add(
        "rto_spacing", "同一消息相邻两次数据发送间隔不小于 RTO",
        not rto_bad,
        f"RTO={script.rto}; all retransmission gaps respected"
        if not rto_bad else "; ".join(rto_bad[:5]),
        expected=f"gap >= {script.rto}", actual=f"violations={len(rto_bad)}",
    )

    # -- 6. ACK chain semantics + ordering ----------------------------------
    ack_rules_ok = True
    ack_problems: list[str] = []
    for mid, ml in ledger.messages.items():
        ack_recs = ml.ack_slots
        delivered = [r for r in ack_recs if r.outcome == Outcome.DELIVERED.value]
        if len(delivered) > 1:
            ack_rules_ok = False
            ack_problems.append(f"{mid} has {len(delivered)} delivered ACK frames")
        if delivered:
            d_slot = delivered[0].slot
            first_data_rx = ml.first_data_delivered_slot
            if first_data_rx is None or d_slot <= first_data_rx:
                ack_rules_ok = False
                ack_problems.append(f"{mid} ACK@{d_slot} not after data reception@{first_data_rx}")
            if ack_recs[-1] is not delivered[0]:
                ack_rules_ok = False
                ack_problems.append(f"{mid} delivered ACK is not the last ACK attempt")
    # State cross-check: every receiver-accepted message has exactly one ACK item.
    rx_set = ledger.receiver_delivered
    ack_item_msgs = set(result.acks.keys())
    if ack_item_msgs != rx_set:
        ack_rules_ok = False
        ack_problems.append(
            f"ACK items {len(ack_item_msgs)} != receiver deliveries {len(rx_set)}"
        )
    state_acked = {m.msg_id for m in result.messages.values() if m.is_acked}
    if state_acked != ledger.e2e_acked:
        ack_rules_ok = False
        ack_problems.append(
            f"state acked {len(state_acked)} != trace e2e {len(ledger.e2e_acked)}"
        )
    add(
        "ack_chain_semantics",
        "每条消息至多一个成功 ACK 且位于最后；ACK 晚于数据接收；状态与轨迹一致",
        ack_rules_ok,
        "ACK chains and state agree with the trace"
        if ack_rules_ok else "; ".join(ack_problems[:5]),
        expected="one terminal ACK per received message",
        actual="ok" if ack_rules_ok else ack_problems[:5],
    )

    # -- 7. duplicate-volume conservation ---------------------------------
    dup_conservation = (
        ledger.duplicate_data_frames == ledger.retx_slots
        == sum(max(0, m.send_count - 1) for m in result.messages.values())
    )
    add(
        "duplicate_conservation",
        "重复发送量守恒: retx 时隙数 == Σ(send_count-1) == 重复数据帧",
        dup_conservation,
        f"data sends={sum(m.send_count for m in result.messages.values())} "
        f"new={ledger.new_slots} retx/dups={ledger.retx_slots}; "
        f"trace duplicate sum={ledger.duplicate_data_frames}",
        expected=ledger.retx_slots,
        actual=ledger.duplicate_data_frames,
    )

    # -- 8. workload / completion (scenario-level) ---------------------------
    workload = script.workload_messages
    add(
        "run_completed", "仿真在 max_slots 内完成且所有消息端到端确认",
        result.completed and len(ledger.e2e_acked) == workload,
        f"completed={result.completed} reason={result.stop_reason}; "
        f"e2e_acked={len(ledger.e2e_acked)}/{workload}",
        expected=workload, actual=len(ledger.e2e_acked),
    )
    add(
        "full_delivery", "端到端交付数 == 脚本注入消息数 (逐组可核对)",
        len(ledger.e2e_acked) == workload and len(rx_set) == workload
        and all(group_table[g]["e2e_acked"] == group_table[g]["workload"]
                and group_table[g]["receiver_delivered"] == group_table[g]["workload"]
                for g in script.group_ids),
        "per-group receiver-delivered / e2e-acked match workload"
        if len(ledger.e2e_acked) == workload else "delivery shortfall",
        expected={g: gspec.messages for g, gspec in zip(script.group_ids, script.groups)},
        actual={g: group_table[g]["e2e_acked"] for g in script.group_ids},
    )

    # -- 9. fixed script actually bites: ACK blackout ----------------------
    bw = next((w for w in script.loss_windows if w.kind == "ack"), None)
    if bw is not None:
        ack_in_bw = [r for r in result.slots if bw.contains(r.slot) and r.frame_class == FrameClass.ACK.value]
        lost_in_bw = [r for r in ack_in_bw if r.outcome == Outcome.LOST.value]
        add(
            "ack_blackout_effective",
            f"ACK 丢失窗口 [{bw.start},{bw.end}) 内所有 ACK 帧均丢失且确有 ACK 发送",
            len(ack_in_bw) > 0 and len(lost_in_bw) == len(ack_in_bw),
            f"ACK slots in blackout={len(ack_in_bw)}, lost={len(lost_in_bw)}",
            expected=f"{len(ack_in_bw)} lost ACKs", actual=f"{len(lost_in_bw)} lost",
        )

    # -- 10. recovery ACK burst from the fixed event script ----------------
    burst_info: dict[str, Any] = {}
    if script.ack_burst is not None:
        b = script.ack_burst.start
        L = script.ack_burst.length
        rx_before = {
            r.msg_id for r in result.slots
            if r.slot < b and r.outcome == Outcome.DELIVERED.value
            and r.frame_class in (FrameClass.NEW.value, FrameClass.RETX.value)
        }
        ackok_before = {
            r.msg_id for r in result.slots
            if r.slot < b and r.frame_class == FrameClass.ACK.value
            and r.outcome == Outcome.DELIVERED.value
        }
        pending_at_b = len(rx_before - ackok_before)
        k = min(L, pending_at_b)
        head = result.slots[b:b + k]
        burst_head_ok = (
            len(head) == k
            and all(r.frame_class == FrameClass.ACK.value and r.outcome == Outcome.DELIVERED.value
                    for r in head)
        )
        window_recs = [r for r in result.slots if b <= r.slot < b + L]
        ack_deliv_window = sum(
            1 for r in window_recs
            if r.frame_class == FrameClass.ACK.value and r.outcome == Outcome.DELIVERED.value
        )
        run_len = 0
        for r in result.slots[b:]:
            if r.frame_class == FrameClass.ACK.value and r.outcome == Outcome.DELIVERED.value:
                run_len += 1
            else:
                break
        burst_info = {
            "start": b, "granted_length": L, "pending_ack_at_recovery": pending_at_b,
            "forced_head_length": k, "burst_head_all_ack_delivered": burst_head_ok,
            "ack_delivered_in_window": ack_deliv_window,
            "consecutive_ack_delivered_run_from_recovery": run_len,
        }
        add(
            "recovery_ack_burst",
            "恢复点起脚本制造连续成功 ACK 突发，长度与积压一致",
            burst_head_ok and pending_at_b >= L and run_len >= L,
            f"pending ACK at slot {b}={pending_at_b}; script grant={L}; "
            f"consecutive delivered-ACK run={run_len}; ACK delivered in window={ack_deliv_window}",
            expected=f"run >= {L} with pending>={L}", actual=f"run={run_len}, pending={pending_at_b}",
        )

    # -- 11. pointwise quota rule reconstruction (quota scheduler only) -----
    if verify_policy and result.scheduler_name == QuotaScheduler.name:
        budget = _budget_from_shares(script)
        used_before = {c: 0 for c in QUOTA_CLASSES}
        rule_bad: list[int] = []
        forced_slots = 0
        for r in result.slots:
            w0 = (r.slot // script.window) * script.window
            # Roll window counters when crossing a window boundary.
            if r.slot == w0:
                used_before = {c: 0 for c in QUOTA_CLASSES}
            cls = FrameClass(r.frame_class).quota_key if r.frame_class != FrameClass.IDLE.value else "idle"
            if r.scheduler_reason.startswith("script-event:forced"):
                forced_slots += 1
                if cls in QUOTA_CLASSES:
                    used_before[cls] += 1
                continue
            if cls not in QUOTA_CLASSES:
                continue
            elig = tuple(c for c in r.eligible_classes if c in QUOTA_CLASSES)
            if elig:
                rem = {c: budget[c] - used_before[c] for c in QUOTA_CLASSES}
                expected_cls = max(elig, key=lambda c: (rem[c], -QUOTA_CLASSES.index(c)))
                if cls != expected_cls:
                    rule_bad.append(r.slot)
            used_before[cls] += 1
        add(
            "quota_rule_pointwise",
            "逐时隙复算: 调度器选择的正是剩余配额最大的合格类别",
            not rule_bad,
            f"reconstructed quota rule matches every non-forced slot "
            f"({forced_slots} script-forced burst slots skipped)"
            if not rule_bad else f"quota rule mismatches at slots {rule_bad[:10]}",
            expected="argmax(budget-used) among eligible", actual=f"mismatches={len(rule_bad)}",
        )

        # -- 12. per-group minimum-frequency turn rule --------------------
        # Reconstruct per-class group eligibility purely from the trace plus
        # the script (arrivals + RTO), then verify the shared LRU turn order
        # the QuotaScheduler applies inside the winning data class.
        arrival_of: dict[str, int] = {}
        for gspec in script.groups:
            for seq in range(gspec.messages):
                arrival_of[f"{gspec.gid}-{seq:02d}"] = gspec.arrival_of(seq)

        # Replay state keyed by msg id.
        sent_before: set[str] = set()
        acked_before: set[str] = set()
        last_send_slot: dict[str, int] = {}
        last_data: dict[str, int | None] = {g: None for g in script.group_ids}
        group_order_index = {g: i for i, g in enumerate(script.group_ids)}
        group_bad: list[int] = []

        def lru_choice(active: list[str]) -> str:
            def gkey(g: str) -> tuple[int, int, int]:
                last = last_data[g]
                if last is None:
                    return (0, -1, group_order_index[g])
                return (1, last, group_order_index[g])
            return min(active, key=gkey)

        for r in result.slots:
            if r.frame_class in (FrameClass.NEW.value, FrameClass.RETX.value):
                # Eligibility at the start of this slot, reconstructed.
                new_active: list[str] = []
                retx_active: list[str] = []
                for gspec in script.groups:
                    g = gspec.gid
                    has_new = False
                    has_retx = False
                    for seq in range(gspec.messages):
                        mid = f"{g}-{seq:02d}"
                        if mid in acked_before:
                            continue
                        if mid not in sent_before:
                            if arrival_of.get(mid, 0) <= r.slot:
                                has_new = True
                        else:
                            last = last_send_slot.get(mid)
                            if last is not None and r.slot >= last + script.rto:
                                has_retx = True
                    if has_new:
                        new_active.append(g)
                    if has_retx:
                        retx_active.append(g)

                if r.frame_class == FrameClass.NEW.value:
                    expected_g = lru_choice(new_active) if new_active else None
                else:
                    expected_g = lru_choice(retx_active) if retx_active else None
                if expected_g is not None and r.gid != expected_g:
                    group_bad.append(r.slot)
                last_data[r.gid] = r.slot

                # Advance replay state with this record.
                if r.msg_id:
                    sent_before.add(r.msg_id)
                    last_send_slot[r.msg_id] = r.slot
            elif r.frame_class == FrameClass.ACK.value and r.outcome == Outcome.DELIVERED.value and r.msg_id:
                acked_before.add(r.msg_id)

        add(
            "group_floor_turn_rule",
            "逐数据时隙复算: 同类候选组按最久未服务轮转，保证每组最低频率",
            not group_bad,
            "LRU round-robin within the selected class matches the trace at every data slot"
            if not group_bad else f"group turn mismatches at slots {group_bad[:10]}",
            expected="oldest last-data-slot among class-eligible groups", actual=f"mismatches={len(group_bad)}",
        )

    return AuditReport(
        scheduler_name=result.scheduler_name,
        completed=result.completed,
        stop_reason=result.stop_reason,
        ledger=ledger,
        group_table=group_table,
        checks=checks,
        burst=burst_info,
    )


def totals_dict(ledger: TraceLedger, group_table: dict[str, dict[str, int]]) -> dict[str, Any]:
    return {
        "total_slots": ledger.total_slots,
        "data_new_slots": ledger.new_slots,
        "data_retx_slots": ledger.retx_slots,
        "ack_slots": ledger.ack_slots,
        "idle_slots": ledger.idle_slots,
        "delivered_frames": ledger.delivered_frames,
        "lost_frames": ledger.lost_frames,
        "receiver_delivered_unique": len(ledger.receiver_delivered),
        "e2e_acked_unique": len(ledger.e2e_acked),
        "duplicate_data_frames": ledger.duplicate_data_frames,
        "duplicate_ack_frames": ledger.duplicate_ack_frames,
        "groups": list(group_table.keys()),
    }
