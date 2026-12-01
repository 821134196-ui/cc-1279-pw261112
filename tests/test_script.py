"""Tests for the fixed event script and JSON round-tripping."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from halflink.model import AckBurst, EventScript, GroupSpec, LossWindow
from halflink.script import build_fixed_script
from halflink.accounting import audit_run
from halflink.simulator import run_quota

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class FixedScriptTests(unittest.TestCase):
    def test_fixed_script_shape(self):
        s = build_fixed_script()
        self.assertEqual([g.gid for g in s.groups], ["g0", "g1", "g2"])
        self.assertEqual(s.workload_messages, 28)
        self.assertTrue(s.ack_loss_at(14))
        self.assertTrue(s.ack_loss_at(53))
        self.assertFalse(s.ack_loss_at(54))
        self.assertTrue(s.data_loss_at(8))
        self.assertFalse(s.data_loss_at(11))
        self.assertTrue(s.burst_active(54))
        self.assertTrue(s.burst_active(69))
        self.assertFalse(s.burst_active(70))

    def test_json_roundtrip_preserves_script(self):
        s = build_fixed_script()
        s2 = EventScript.from_json(s.to_json())
        self.assertEqual(s2, s)

    def test_custom_script_from_dict_with_burst(self):
        d = {
            "name": "json-driven",
            "groups": [{"gid": "a", "messages": 3},
                       {"gid": "b", "messages": 2, "arrival_slot": 2, "arrival_step": 2}],
            "rto": 5,
            "window": 8,
            "class_shares": {"ack": 0.3, "retx": 0.3, "new": 0.4},
            "loss_windows": [{"kind": "ack", "start": 3, "end": 9}],
            "ack_burst": {"start": 9, "length": 5},
        }
        s = EventScript.from_dict(d)
        self.assertEqual(s.workload_messages, 5)
        self.assertEqual(s.groups[1].arrival_of(0), 2)
        self.assertEqual(s.groups[1].arrival_of(1), 4)
        self.assertIsInstance(s.loss_windows[0], LossWindow)
        self.assertIsInstance(s.ack_burst, AckBurst)
        self.assertTrue(s.burst_active(10))
        # Re-serialise and reload.
        self.assertEqual(EventScript.from_json(s.to_json()), s)

    def test_shares_must_sum_to_one(self):
        with self.assertRaises(ValueError):
            EventScript(
                name="bad",
                groups=(GroupSpec("g0", 1),),
                class_shares={"ack": 0.5, "retx": 0.5, "new": 0.5},
            )

    def test_duplicate_group_ids_rejected(self):
        with self.assertRaises(ValueError):
            EventScript(name="bad", groups=(GroupSpec("g0", 1), GroupSpec("g0", 1)))

    def test_shipped_json_scenario_matches_built_script_and_pins(self):
        path = os.path.join(ROOT, "scenarios", "fixed_ack_burst.json")
        with open(path, "r", encoding="utf-8") as f:
            shipped = EventScript.from_json(f.read())
        self.assertEqual(shipped, build_fixed_script())
        result = run_quota(shipped)
        audit = audit_run(result)
        self.assertTrue(audit.passed, msg="; ".join(c.detail for c in audit.failed_checks))
        self.assertEqual(result.total_slots, 87)
        self.assertEqual(len(audit.ledger.e2e_acked), 28)


if __name__ == "__main__":
    unittest.main(verbosity=2)
