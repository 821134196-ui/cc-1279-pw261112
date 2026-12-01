"""The fixed event script used by the canonical verification scenario.

The script is deliberately data-driven and deterministic (no RNG):

* Three terminal groups with asymmetric workloads share one half-duplex
  slotted link.  Group ``g0`` is heavy (14 messages), ``g1`` medium
  (8), ``g2`` light (6) -- 28 end-to-end messages in total.
* A short scripted *data* loss window early on exercises the
  data-loss -> timeout -> retransmission path.
* A long *ACK blackout* ``[ACK_BLACKOUT_START, ACK_BLACKOUT_END)`` drops
  every acknowledgment.  Senders time out and retransmit; without quota
  protection the retransmission storm would crowd out the groups that
  still have brand-new data to send.
* At recovery the script fires an explicit ``AckBurst`` event: the
  receiver flushes its accumulated ACK backlog in a consecutive burst of
  ACK slots (the blackout ends exactly when the burst starts, so every
  burst ACK is delivered).

The same script is fed to every scheduler so the comparison is apples to
apples, and it can be serialised to JSON and reloaded.
"""

from __future__ import annotations

from .model import AckBurst, EventScript, GroupSpec, LossWindow

# --- Fixed scenario constants (single source of truth for the demo) ----
GROUPS: tuple[GroupSpec, ...] = (
    GroupSpec(gid="g0", messages=14, arrival_slot=0, weight=1.0),
    GroupSpec(gid="g1", messages=8, arrival_slot=0, weight=1.0),
    GroupSpec(gid="g2", messages=6, arrival_slot=0, weight=1.0),
)

RTO = 6
WINDOW = 12
CLASS_SHARES = {"ack": 0.25, "retx": 0.35, "new": 0.40}
GROUP_MIN_SHARE = 1.0 / 3.0

DATA_LOSS_WINDOW = LossWindow(kind="data", start=8, end=11)

ACK_BLACKOUT_START = 14
ACK_BLACKOUT_END = 54  # exclusive; recovery + ACK burst start here
ACK_BLACKOUT = LossWindow(kind="ack", start=ACK_BLACKOUT_START, end=ACK_BLACKOUT_END)

ACK_BURST = AckBurst(start=ACK_BLACKOUT_END, length=16)

MAX_SLOTS = 400

SCRIPT_NAME = "fixed-ack-blackout-recovery-burst"
SCRIPT_DESCRIPTION = (
    "3 groups / 28 messages; scripted data loss [8,11); continuous ACK loss "
    "[14,54); recovery ACK burst of 16 slots from slot 54."
)


def build_fixed_script() -> EventScript:
    """Return a fresh instance of the canonical fixed event script."""
    return EventScript(
        name=SCRIPT_NAME,
        description=SCRIPT_DESCRIPTION,
        groups=GROUPS,
        rto=RTO,
        max_slots=MAX_SLOTS,
        window=WINDOW,
        class_shares=dict(CLASS_SHARES),
        group_min_share=GROUP_MIN_SHARE,
        loss_windows=(DATA_LOSS_WINDOW, ACK_BLACKOUT),
        ack_burst=ACK_BURST,
    )


# Convenience singleton for callers that only need the canonical script.
FIXED_SCRIPT: EventScript = build_fixed_script()


def build_balanced_script(messages_per_group: int = 10) -> EventScript:
    """Equal-workload variant used to evidence the per-group floor.

    Three groups inject the same number of messages and share the same
    blackout / recovery-burst shape.  Under the quota scheduler the realized
    per-group data-slot counts stay within two slots of each other even
    though retransmission demand differs slightly.
    """
    bw_start, bw_end, burst_len = 12, 44, 12
    return EventScript(
        name=f"balanced-floor-{messages_per_group}",
        description=(
            f"3 equal groups x {messages_per_group} messages; ACK loss "
            f"[{bw_start},{bw_end}); recovery ACK burst of {burst_len} slots."
        ),
        groups=tuple(
            GroupSpec(gid=f"g{i}", messages=messages_per_group, arrival_slot=0, weight=1.0)
            for i in range(3)
        ),
        rto=RTO,
        max_slots=MAX_SLOTS,
        window=WINDOW,
        class_shares=dict(CLASS_SHARES),
        group_min_share=GROUP_MIN_SHARE,
        loss_windows=(DATA_LOSS_WINDOW, LossWindow(kind="ack", start=bw_start, end=bw_end)),
        ack_burst=AckBurst(start=bw_end, length=burst_len),
    )
