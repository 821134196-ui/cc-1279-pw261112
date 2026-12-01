"""halflink — quota-allocated scheduling for groups sharing a half-duplex link.

Public entry points:

* :func:`halflink.script.build_fixed_script` — the canonical fixed event script
  (ACK blackout followed by a recovery ACK burst).
* :func:`halflink.simulator.run_quota` / :func:`run_naive` — execute a script.
* :func:`halflink.accounting.audit_run` — independent trace reconstruction and
  invariant checks for the three accounting dimensions.
"""

from .accounting import AuditReport, TraceLedger, audit_run, reconstruct_trace
from .model import EventScript, RunResult, SlotRecord
from .script import FIXED_SCRIPT, build_balanced_script, build_fixed_script
from .simulator import run_naive, run_quota, run_script
from .scheduler import QuotaScheduler, StrictRetxScheduler

__all__ = [
    "AuditReport",
    "TraceLedger",
    "EventScript",
    "RunResult",
    "SlotRecord",
    "FIXED_SCRIPT",
    "build_fixed_script",
    "run_quota",
    "run_naive",
    "run_script",
    "audit_run",
    "reconstruct_trace",
    "QuotaScheduler",
    "StrictRetxScheduler",
]

__version__ = "1.0.0"
