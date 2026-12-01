"""Unit tests for the quota scheduler's allocation rules."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from halflink.model import AckBurst, EventScript, FrameClass, GroupSpec, LossWindow, Message, AckItem
from halflink.scheduler import QuotaScheduler, SchedContext, StrictRetxScheduler


def make_script(**overrides) -> EventScript:
    params = dict(
        name="unit",
        groups=(GroupSpec("g0", 10), GroupSpec("g1", 10), GroupSpec("g2", 10)),
        rto=4,
        window=12,
        class_shares={"ack": 0.25, "retx": 0.35, "new": 0.40},
    )
    params.update(overrides)
    return EventScript(**params)


def msg(gid: str, tag: str) -> Message:
    return Message(msg_id=f"{gid}-{tag}", gid=gid, seq=0, arrival_slot=0)


def ack(gid: str = "g0", mid: str = "g0-a0") -> AckItem:
    return AckItem(msg_id=mid, gid=gid, created_slot=0)


def context(slot: int, *, with_ack=True, with_retx=True, with_new=True) -> SchedContext:
    return SchedContext(
        slot=slot,
        group_ids=["g0", "g1", "g2"],
        ack_head=ack() if with_ack else None,
        new_by_group={g: [msg(g, f"n{slot}")] for g in ("g0", "g1", "g2")} if with_new else {g: [] for g in ("g0", "g1", "g2")},
        retx_by_group={g: [msg(g, f"r{slot}")] for g in ("g0", "g1", "g2")} if with_retx else {g: [] for g in ("g0", "g1", "g2")},
    )


class QuotaWindowTests(unittest.TestCase):
    def test_budgets_sum_to_window_and_match_largest_remainder(self):
        sched = QuotaScheduler(make_script())
        # shares .25/.35/.40 over W=12 -> floors 3/4/4, one remainder to new
        self.assertEqual(sched.budget, {"ack": 3, "retx": 4, "new": 5})
        self.assertEqual(sum(sched.budget.values()), 12)

        for w in (5, 7, 10, 13, 20):
            s = QuotaScheduler(make_script(window=w))
            self.assertEqual(sum(s.budget.values()), w)
            for c in ("ack", "retx", "new"):
                self.assertIn(s.budget[c], (int(w * s.shares[c]), int(w * s.shares[c]) + 1))

    def test_all_backlogged_counts_match_budget_each_window(self):
        sched = QuotaScheduler(make_script())
        per_window: list[dict[str, int]] = [
            {"ack": 0, "retx": 0, "new": 0} for _ in range(3)
        ]
        for slot in range(36):
            d = sched.dispatch(context(slot), slot)
            key = d.frame_class.quota_key
            per_window[slot // 12][key] += 1
        for w_idx, counts in enumerate(per_window):
            # With every class permanently backlogged, the max-remaining rule
            # realizes the window budgets exactly, window after window.
            self.assertEqual(counts, {"ack": 3, "retx": 4, "new": 5},
                             msg=f"window {w_idx} allocation {counts}")

    def test_idle_class_quota_is_redistributed_no_slot_wasted(self):
        sched = QuotaScheduler(make_script())
        counts = {"ack": 0, "retx": 0, "new": 0}
        for slot in range(12):
            d = sched.dispatch(context(slot, with_ack=False), slot)
            counts[d.frame_class.quota_key] += 1
        self.assertEqual(sum(counts.values()), 12)
        self.assertEqual(counts["ack"], 0)
        self.assertGreater(counts["retx"], 0)
        self.assertGreater(counts["new"], 0)

    def test_forced_burst_is_accounted_as_ack(self):
        sched = QuotaScheduler(make_script())
        d = sched.dispatch(context(0), 0, forced="ack")
        self.assertIs(d.frame_class, FrameClass.ACK)
        self.assertTrue(d.forced)
        self.assertEqual(d.msg_id, "g0-a0")
        self.assertEqual(sched.used["ack"], 1)
        self.assertEqual(sched.remaining()["ack"], sched.budget["ack"] - 1)


class GroupFloorTests(unittest.TestCase):
    def test_lru_round_robin_cycles_through_active_groups(self):
        sched = QuotaScheduler(make_script())
        chosen = []
        for slot in range(9):
            ctx = SchedContext(
                slot=slot,
                group_ids=["g0", "g1", "g2"],
                ack_head=None,
                new_by_group={g: [msg(g, f"n{slot}")] for g in ("g0", "g1", "g2")},
                retx_by_group={g: [] for g in ("g0", "g1", "g2")},
            )
            d = sched.dispatch(ctx, slot)
            self.assertIs(d.frame_class, FrameClass.NEW)
            chosen.append(d.gid)
        self.assertEqual(chosen, ["g0", "g1", "g2"] * 3)

    def test_floor_holds_when_one_group_has_more_queue(self):
        # g0 always has a new head; g1/g2 only appear as heads via same lists;
        # the LRU turn must still rotate rather than stick to g0.
        sched = QuotaScheduler(make_script())
        chosen = []
        for slot in range(6):
            ctx = SchedContext(
                slot=slot,
                group_ids=["g0", "g1", "g2"],
                ack_head=None,
                new_by_group={
                    "g0": [msg("g0", "n0"), msg("g0", "n1"), msg("g0", "n2")],
                    "g1": [msg("g1", "n0")],
                    "g2": [msg("g2", "n0")],
                },
                retx_by_group={g: [] for g in ("g0", "g1", "g2")},
            )
            d = sched.dispatch(ctx, slot)
            chosen.append(d.gid)
        # LRU turn depends only on active groups, not queue depth: strict cycle.
        self.assertEqual(chosen, ["g0", "g1", "g2", "g0", "g1", "g2"])

    def test_inactive_group_does_not_block_turn(self):
        sched = QuotaScheduler(make_script())
        chosen = []
        for slot in range(4):
            active_new = {"g0": [msg("g0", str(slot))], "g1": [], "g2": [msg("g2", str(slot))]}
            ctx = SchedContext(
                slot=slot, group_ids=["g0", "g1", "g2"], ack_head=None,
                new_by_group=active_new,
                retx_by_group={g: [] for g in ("g0", "g1", "g2")},
            )
            d = sched.dispatch(ctx, slot)
            chosen.append(d.gid)
        self.assertEqual(chosen[:2], ["g0", "g2"])  # g1 absent -> two-group turn
        self.assertEqual(chosen[2:], ["g0", "g2"])


class NaiveBaselineTests(unittest.TestCase):
    def test_strict_priority_retx_over_ack_over_new(self):
        sched = StrictRetxScheduler(make_script())
        d = sched.dispatch(context(0), 0)
        self.assertIs(d.frame_class, FrameClass.RETX)
        self.assertEqual(d.reason.split(";")[0], "naive:priority-retx")

        d2 = sched.dispatch(context(1, with_retx=False), 1)
        self.assertIs(d2.frame_class, FrameClass.ACK)

        d3 = sched.dispatch(context(2, with_retx=False, with_ack=False), 2)
        self.assertIs(d3.frame_class, FrameClass.NEW)

    def test_naive_global_fifo_picks_first_group(self):
        sched = StrictRetxScheduler(make_script())
        d = sched.dispatch(context(0), 0)
        self.assertEqual(d.gid, "g0")


if __name__ == "__main__":
    unittest.main(verbosity=2)
