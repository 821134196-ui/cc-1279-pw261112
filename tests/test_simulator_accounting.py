"""End-to-end simulation and independent accounting tests."""

import dataclasses
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from halflink.accounting import audit_run, reconstruct_trace
from halflink.model import (
    EventScript,
    FrameClass,
    GroupSpec,
    LossWindow,
)
from halflink.script import build_balanced_script, build_fixed_script
from halflink.simulator import run_naive, run_quota


def pre_recovery_new_counts(result, recovery_slot: int) -> dict[str, int]:
    out = {g.gid: 0 for g in result.script.groups}
    for r in result.slots:
        if r.slot >= recovery_slot:
            break
        if r.frame_class == FrameClass.NEW.value and r.gid in out:
            out[r.gid] += 1
    return out


class HandOracleTests(unittest.TestCase):
    def test_two_messages_no_loss_exact_slot_sequence(self):
        """Hand-computed oracle: 1 group, 2 messages, no loss, RTO=3.

        Slot 0: only new work -> send g0-00 (delivered, ACK queued).
        Slot 1: ACK vs new g0-01; new has the largest remaining quota ->
                send g0-01 (delivered, second ACK queued).
        Slot 2: only ACK eligible -> deliver ACK of g0-00.
        Slot 3: deliver ACK of g0-01 -> all acked, run stops.
        """
        script = EventScript(
            name="hand-oracle",
            groups=(GroupSpec("g0", messages=2),),
            rto=3,
            max_slots=50,
            window=12,
        )
        result = run_quota(script)
        audit = audit_run(result)

        self.assertTrue(audit.passed, msg="; ".join(c.detail for c in audit.failed_checks))
        self.assertTrue(result.completed)
        self.assertEqual(result.total_slots, 4)
        expected = [
            (0, FrameClass.NEW.value, "delivered", "g0", "g0-00"),
            (1, FrameClass.NEW.value, "delivered", "g0", "g0-01"),
            (2, FrameClass.ACK.value, "delivered", "g0", "g0-00"),
            (3, FrameClass.ACK.value, "delivered", "g0", "g0-01"),
        ]
        actual = [
            (r.slot, r.frame_class, r.outcome, r.gid, r.msg_id) for r in result.slots
        ]
        self.assertEqual(actual, expected)

        ledger = reconstruct_trace(result.slots)
        self.assertEqual(ledger.new_slots, 2)
        self.assertEqual(ledger.retx_slots, 0)
        self.assertEqual(ledger.ack_slots, 2)
        self.assertEqual(ledger.duplicate_data_frames, 0)
        self.assertEqual(len(ledger.e2e_acked), 2)

    def test_continuous_ack_loss_forces_retransmit_then_recovery(self):
        script = EventScript(
            name="ack-blackout-mini",
            groups=(GroupSpec("g0", messages=1),),
            rto=2,
            max_slots=80,
            window=6,
            loss_windows=(LossWindow(kind="ack", start=1, end=12),),
        )
        result = run_quota(script)
        audit = audit_run(result)
        self.assertTrue(audit.passed, msg="; ".join(c.detail for c in audit.failed_checks))
        self.assertTrue(result.completed, result.stop_reason)

        ledger = reconstruct_trace(result.slots)
        # The ACK sent during [1,12) is lost; the sender must retransmit the
        # data at least once before the ACK finally gets through.
        lost_acks = [r for r in result.slots
                     if r.frame_class == FrameClass.ACK.value and r.outcome == "lost"]
        self.assertGreaterEqual(len(lost_acks), 1)
        self.assertGreaterEqual(ledger.retx_slots, 1)
        self.assertEqual(len(ledger.e2e_acked), 1)
        # Every retransmission is a duplicate send and is counted.
        self.assertEqual(ledger.duplicate_data_frames, ledger.retx_slots)


class FixedScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.script = build_fixed_script()
        cls.result = run_quota(cls.script)
        cls.audit = audit_run(cls.result, verify_policy=True)
        cls.naive = run_naive(cls.script)
        cls.naive_audit = audit_run(cls.naive, verify_policy=False)

    def test_all_audit_checks_pass(self):
        failed = [(c.check_id, c.detail) for c in self.audit.checks if not c.ok]
        self.assertEqual(failed, [])

    def test_headline_accounting_numbers_are_pinned(self):
        """The three accounting dimensions must match the fixed script exactly."""
        t = self.audit.ledger
        self.assertTrue(self.result.completed)
        # Actual slots ledger.
        self.assertEqual(t.total_slots, 87)
        self.assertEqual(t.new_slots, 28)
        self.assertEqual(t.retx_slots, 21)
        self.assertEqual(t.ack_slots, 38)
        self.assertEqual(t.idle_slots, 0)
        self.assertEqual(t.delivered_frames, 76)
        self.assertEqual(t.lost_frames, 11)
        # End-to-end delivery.
        self.assertEqual(len(t.receiver_delivered), 28)
        self.assertEqual(len(t.e2e_acked), 28)
        gt = self.audit.group_table
        self.assertEqual({g: gt[g]["e2e_acked"] for g in ("g0", "g1", "g2")},
                         {"g0": 14, "g1": 8, "g2": 6})
        self.assertEqual({g: gt[g]["workload"] for g in ("g0", "g1", "g2")},
                         {"g0": 14, "g1": 8, "g2": 6})
        # Duplicate volume.
        self.assertEqual(t.duplicate_data_frames, 21)
        self.assertEqual(t.duplicate_ack_frames, 10)
        self.assertEqual(sum(m.send_count for m in self.result.messages.values()), 49)

    def test_recovery_burst_shape(self):
        b = self.script.ack_burst
        self.assertIsNotNone(b)
        info = self.audit.burst
        self.assertEqual(info["pending_ack_at_recovery"], 20)
        self.assertEqual(info["consecutive_ack_delivered_run_from_recovery"], 16)
        self.assertEqual(info["ack_delivered_in_window"], 16)
        self.assertTrue(info["burst_head_all_ack_delivered"])
        # Blackout bit: all ACK slots inside [14,54) were lost.
        bw = self.script.loss_windows[1]
        ack_in_bw = [r for r in self.result.slots
                     if bw.contains(r.slot) and r.frame_class == FrameClass.ACK.value]
        self.assertEqual(len(ack_in_bw), 10)
        self.assertTrue(all(r.outcome == "lost" for r in ack_in_bw))

    def test_deterministic_replay(self):
        other = run_quota(build_fixed_script())
        self.assertEqual(
            [r.to_dict() for r in self.result.slots],
            [r.to_dict() for r in other.slots],
        )

    def test_quota_protects_smooth_groups_where_naive_starves_them(self):
        rec = self.script.ack_burst.start
        q_pre = pre_recovery_new_counts(self.result, rec)
        n_pre = pre_recovery_new_counts(self.naive, rec)
        # Quota: every message of the two lighter, smoothly-running groups
        # has had its first send before recovery; heavy g0 also mostly launched.
        self.assertEqual(q_pre, {"g0": 11, "g1": 8, "g2": 6})
        # Naive strict-retx: the two other groups are completely crowded out.
        self.assertEqual(n_pre, {"g0": 9, "g1": 0, "g2": 0})
        # The quota run is strictly leaner in duplicates and slots.
        qt = self.audit.ledger
        nt = self.naive_audit.ledger
        self.assertLess(qt.duplicate_data_frames, nt.duplicate_data_frames)
        self.assertLess(qt.total_slots, nt.total_slots)
        # Naive trace still satisfies every accounting identity.
        identity_ids = {
            "slots_contiguous", "slot_category_sum", "frame_outcome_sum",
            "frame_references_valid", "attempt_numbering_and_state",
            "new_once_rule", "rto_spacing", "ack_chain_semantics",
            "duplicate_conservation",
        }
        for c in self.naive_audit.checks:
            if c.check_id in identity_ids:
                self.assertTrue(c.ok, msg=f"naive identity {c.check_id}: {c.detail}")


class BalancedFloorTests(unittest.TestCase):
    def test_equal_workload_groups_share_data_slots_evenly(self):
        script = build_balanced_script(messages_per_group=10)
        result = run_quota(script)
        audit = audit_run(result, verify_policy=True)
        failed = [(c.check_id, c.detail) for c in audit.checks if not c.ok]
        self.assertEqual(failed, [])
        self.assertTrue(result.completed)

        gt = audit.group_table
        data_slots = {g: gt[g]["data_slots"] for g in script.group_ids}
        e2e = {g: gt[g]["e2e_acked"] for g in script.group_ids}
        self.assertEqual(e2e, {"g0": 10, "g1": 10, "g2": 10})
        # Strict LRU floor keeps every group within 2 data slots of the rest.
        self.assertLessEqual(max(data_slots.values()) - min(data_slots.values()), 2,
                             msg=f"unbalanced per-group data slots: {data_slots}")
        # Each group actually exercised new + retransmission traffic.
        for g in script.group_ids:
            self.assertGreaterEqual(gt[g]["new_slots"], 10)
            self.assertGreaterEqual(gt[g]["retx_slots"], 1)


class AuditTamperDetectionTests(unittest.TestCase):
    def test_corrupted_state_send_count_is_detected(self):
        result = run_quota(build_fixed_script())
        result.messages["g0-00"].send_count += 7
        audit = audit_run(result)
        self.assertFalse(audit.passed)
        failed_ids = {c.check_id for c in audit.failed_checks}
        self.assertIn("attempt_numbering_and_state", failed_ids)

    def test_tampered_trace_outcome_is_detected(self):
        result = run_quota(build_fixed_script())
        # Flip one delivered data record to lost in the trace copy.
        idx = next(i for i, r in enumerate(result.slots)
                   if r.frame_class == FrameClass.NEW.value and r.outcome == "delivered")
        tampered = dataclasses.replace(result.slots[idx], outcome="lost")
        slots = list(result.slots)
        slots[idx] = tampered
        result2 = dataclasses.replace(result, slots=slots)
        audit = audit_run(result2)
        self.assertFalse(audit.passed)

    def test_reconstruct_ledger_matches_csv_style_counts(self):
        result = run_quota(build_fixed_script())
        ledger = reconstruct_trace(result.slots)
        self.assertEqual(
            ledger.class_counts["data_new"] + ledger.class_counts["data_retx"]
            + ledger.class_counts["ack"] + ledger.class_counts.get("idle", 0),
            len(result.slots),
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
