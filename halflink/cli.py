"""Command-line entry point: run the fixed scenario, audit, and write artifacts."""

from __future__ import annotations

import argparse
import sys

from .accounting import audit_run
from .model import EventScript
from .report import render_comparison, render_headline, write_artifacts
from .script import build_fixed_script
from .simulator import run_naive, run_quota


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="halflink",
        description="Simulate terminal groups sharing a half-duplex slotted link "
        "with quota allocation across ACK / retransmission / new-data slots.",
    )
    p.add_argument("--script", help="path to a JSON event script (default: built-in fixed script)")
    p.add_argument("--out", default="artifacts", help="directory for report/trace/metrics (default: artifacts)")
    p.add_argument("--no-baseline", action="store_true", help="skip the naive strict-priority comparison run")
    p.add_argument("--quiet", action="store_true", help="only print the final PASS/FAIL line")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    if args.script:
        with open(args.script, "r", encoding="utf-8") as f:
            script = EventScript.from_json(f.read())
    else:
        script = build_fixed_script()

    quota_result = run_quota(script)
    quota_audit = audit_run(quota_result, verify_policy=True)

    naive_result = None
    naive_audit = None
    if not args.no_baseline:
        naive_result = run_naive(script)
        # Policy-rule checks only apply to the quota scheduler; the naive run
        # is still checked for all trace/accounting identities.
        naive_audit = audit_run(naive_result, verify_policy=False)

    report = render_headline(quota_result, quota_audit)
    if naive_result is not None and naive_audit is not None:
        report += render_comparison(quota_result, quota_audit, naive_result, naive_audit)
        report += "\n\n朴素基线的会计恒等式审计 (仅与调度策略无关的逐点核算):\n"
        identity_ids = {
            "slots_contiguous", "slot_category_sum", "frame_outcome_sum",
            "frame_references_valid", "attempt_numbering_and_state", "new_once_rule",
            "rto_spacing", "ack_chain_semantics", "duplicate_conservation",
        }
        for c in naive_audit.checks:
            if c.check_id in identity_ids:
                mark = "PASS" if c.ok else "FAIL"
                report += f"  [{mark}] {c.check_id:<28} {c.detail}\n"
        n_identity_failed = [c.check_id for c in naive_audit.checks
                              if c.check_id in identity_ids and not c.ok]
        report += (f"  -> 会计恒等式: {'全部对平' if not n_identity_failed else f'失败 {n_identity_failed}'}\n")

    paths = write_artifacts(
        args.out, quota_result, quota_audit, naive_result, naive_audit, report
    )

    if args.quiet:
        print(f"quota audit passed={quota_audit.passed} completed={quota_result.completed} "
              f"slots={quota_result.total_slots} artifacts={args.out}")
    else:
        print(report)
        print("\nArtifacts written:")
        for label, path in paths.items():
            print(f"  {label:<18} {path}")

    critical_ok = quota_result.completed and quota_audit.passed
    if not critical_ok:
        print("\nVERIFICATION FAILED: quota run did not complete or audit checks failed.", file=sys.stderr)
        for c in quota_audit.failed_checks:
            print(f"  FAIL {c.check_id}: {c.detail}", file=sys.stderr)
        return 1
    print("\nVERIFICATION OK: 端到端交付 / 实际时隙 / 重复发送量 三项核算全部对平。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
