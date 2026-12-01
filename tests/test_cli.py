"""Subprocess-level tests for the runnable entry points and artifacts."""

import json
import os
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNNER = os.path.join(ROOT, "run_scenario.py")


class CliTests(unittest.TestCase):
    def test_run_scenario_fixed_script_exits_zero_and_writes_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "art")
            proc = subprocess.run(
                [sys.executable, RUNNER, "--out", out],
                cwd=ROOT, capture_output=True, text=True, timeout=120,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
            self.assertIn("VERIFICATION OK", proc.stdout)

            for name in ("report.txt", "metrics.json", "trace_quota.csv", "trace_naive.csv"):
                path = os.path.join(out, name)
                self.assertTrue(os.path.isfile(path), msg=f"missing {name}")

            with open(os.path.join(out, "metrics.json"), encoding="utf-8") as f:
                metrics = json.load(f)
            self.assertTrue(metrics["quota"]["passed"])
            self.assertTrue(metrics["quota"]["completed"])
            totals = metrics["quota"]["totals"]
            self.assertEqual(totals["total_slots"], 87)
            self.assertEqual(totals["e2e_acked_unique"], 28)
            self.assertEqual(totals["duplicate_data_frames"], 21)

            with open(os.path.join(out, "trace_quota.csv"), encoding="utf-8") as f:
                rows = f.read().strip().splitlines()
            self.assertEqual(len(rows), 88)  # header + 87 slot records

    def test_python_m_dash_halflink_quiet(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "art")
            env = dict(os.environ, PYTHONPATH=ROOT)
            proc = subprocess.run(
                [sys.executable, "-m", "halflink", "--quiet", "--out", out, "--no-baseline"],
                cwd=ROOT, capture_output=True, text=True, timeout=120, env=env,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
            self.assertIn("quota audit passed=True", proc.stdout)

    def test_custom_json_script_argument(self):
        script = {
            "name": "cli-tiny",
            "groups": [{"gid": "x", "messages": 2}],
            "rto": 3,
            "window": 12,
            "class_shares": {"ack": 0.25, "retx": 0.35, "new": 0.40},
        }
        with tempfile.TemporaryDirectory() as tmp:
            script_path = os.path.join(tmp, "tiny.json")
            with open(script_path, "w", encoding="utf-8") as f:
                json.dump(script, f)
            out = os.path.join(tmp, "art")
            proc = subprocess.run(
                [sys.executable, RUNNER, "--script", script_path, "--out", out, "--no-baseline"],
                cwd=ROOT, capture_output=True, text=True, timeout=120,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
            self.assertIn("VERIFICATION OK", proc.stdout)
            with open(os.path.join(out, "metrics.json"), encoding="utf-8") as f:
                metrics = json.load(f)
            self.assertEqual(metrics["quota"]["totals"]["total_slots"], 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
