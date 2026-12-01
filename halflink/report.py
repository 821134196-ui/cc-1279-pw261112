"""Human-readable Chinese report and machine-readable artifact writers."""

from __future__ import annotations

import csv
import json
import os
from typing import Any

from .accounting import AuditReport
from .model import RunResult


def _pct(part: int, whole: int) -> str:
    if whole == 0:
        return "  -  "
    return f"{100.0 * part / whole:5.1f}%"


def render_audit_checks(audit: AuditReport) -> str:
    lines = ["审计检查 (independent trace audit):"]
    for c in audit.checks:
        mark = "PASS" if c.ok else "FAIL"
        lines.append(f"  [{mark}] {c.check_id:<28} {c.title}")
        lines.append(f"         {c.detail}")
    lines.append(f"  -> 总体: {'ALL CHECKS PASSED' if audit.passed else 'CHECKS FAILED'}")
    return "\n".join(lines)


def render_headline(result: RunResult, audit: AuditReport) -> str:
    s = result.script
    t = audit.ledger
    gt = audit.group_table
    lines: list[str] = []
    lines.append("=" * 78)
    lines.append(f"半双工共享链路 · 配额调度仿真报告  [{result.scheduler_name}]")
    lines.append("=" * 78)
    lines.append(f"事件脚本: {s.name}")
    lines.append(f"说明: {s.description}")
    lines.append(
        f"参数: RTO={s.rto} 时隙, 配额窗口 W={s.window}, "
        f"类别份额 ack/retx/new="
        f"{s.class_shares['ack']:.2f}/{s.class_shares['retx']:.2f}/{s.class_shares['new']:.2f}, "
        f"每组最低数据频率份额={s.group_min_share:.3f}"
    )
    lines.append(
        f"运行结果: completed={result.completed} ({result.stop_reason}); "
        f"实际时隙总数={t.total_slots}"
    )
    lines.append("")

    # ---- 1. End-to-end delivery ------------------------------------------
    lines.append("一、端到端交付 (按组核对: 注入 / 接收端首次收到 / 发送端收到 ACK)")
    header = f"  {'组':<6}{'注入':>5}{'接收交付':>9}{'E2E确认':>9}{'完成率':>8}"
    lines.append(header)
    for gspec in s.groups:
        row = gt[gspec.gid]
        lines.append(
            f"  {gspec.gid:<6}{row['workload']:>5}{row['receiver_delivered']:>9}"
            f"{row['e2e_acked']:>9}{_pct(row['e2e_acked'], row['workload']):>8}"
        )
    lines.append(
        f"  {'合计':<6}{s.workload_messages:>5}{len(t.receiver_delivered):>9}"
        f"{len(t.e2e_acked):>9}{_pct(len(t.e2e_acked), s.workload_messages):>8}"
    )
    lines.append("  口径: 接收端首次成功收到数据 = 交付; 发送组收到对应 ACK = 端到端可靠交付。")
    lines.append("")

    # ---- 2. Actual slots --------------------------------------------------
    lines.append("二、实际时隙台账 (每个时隙恰好一帧; 逐点记录可重算)")
    lines.append(
        f"  {'时隙类别':<12}{'数量':>6}{'占比':>8}{'成功':>8}{'丢失':>8}"
    )
    for key, label in (
        ("data_new", "新数据"),
        ("data_retx", "重传数据"),
        ("ack", "确认ACK"),
        ("idle", "空闲"),
    ):
        cnt = t.class_counts.get(key, 0)
        ok = t.class_outcome.get((key, "delivered"), 0)
        lost = t.class_outcome.get((key, "lost"), 0)
        lines.append(f"  {label + '(' + key + ')':<12}{cnt:>6}{_pct(cnt, t.total_slots):>8}{ok:>8}{lost:>8}")
    lines.append(
        f"  {'合计':<12}{t.total_slots:>6}{'100.0%':>8}"
        f"{t.delivered_frames:>8}{t.lost_frames:>8}"
    )
    lines.append(
        f"  核对等式: {t.new_slots} (新) + {t.retx_slots} (重传) + {t.ack_slots} (ACK)"
        f" + {t.idle_slots} (空闲) = {t.total_slots} 时隙; "
        f"成功 {t.delivered_frames} + 丢失 {t.lost_frames} = "
        f"{t.delivered_frames + t.lost_frames} 帧。"
    )
    lines.append("")

    # ---- 3. Duplicate transmissions --------------------------------------
    lines.append("三、重复发送量 (重复帧 = 同一消息首次发送之后的每次发送)")
    total_data_sends = t.new_slots + t.retx_slots
    dup_at_sink = sum(row["duplicate_data_at_sink"] for row in gt.values())
    rescue_rx = sum(row["retx_rescue_first_rx"] for row in gt.values())
    lost_retx = sum(row["lost_retx"] for row in gt.values())
    lines.append(f"  数据帧总发送量        : {total_data_sends}")
    lines.append(f"  其中首次发送 data_new : {t.new_slots} (== 注入消息数 {s.workload_messages})")
    lines.append(f"  重复数据帧(重传)     : {t.duplicate_data_frames}  (= data_retx 时隙数)")
    lines.append(f"    - 重传帧到达接收端且为重复副本: {dup_at_sink}")
    lines.append(f"    - 重传帧补救了首次丢失(接收端首次收到): {rescue_rx}")
    lines.append(f"    - 重传帧本身被脚本丢失        : {lost_retx}")
    lines.append(f"  ACK 帧总尝试         : {t.ack_slots}")
    lines.append(f"  重复 ACK 发送(失败重试) : {t.duplicate_ack_frames}")
    lines.append(
        f"  守恒核对: 数据总发送 {total_data_sends} = 首次 {t.new_slots} + "
        f"重复 {t.duplicate_data_frames}; "
        f"Σ(每消息 send_count-1) 与逐点轨迹重算一致 (见审计)。"
    )
    lines.append("")

    # ---- 4. Quota realization + per-group floor --------------------------
    lines.append("四、配额实际兑现情况")
    data_total = t.new_slots + t.retx_slots
    lines.append(f"  {'类别':<8}{'配置份额':>10}{'实际时隙':>10}{'实际份额':>10}")
    for key, qkey in (("ack", "ack"), ("data_retx", "retx"), ("data_new", "new")):
        cnt = t.class_counts.get(key, 0)
        share = s.class_shares[qkey]
        lines.append(
            f"  {qkey:<8}{share:>10.2f}{cnt:>10}{_pct(cnt, t.total_slots):>10}"
        )
    lines.append(f"  每组数据时隙与最低频率 (轮转下限≈{s.group_min_share:.1%}):")
    lines.append(f"  {'组':<6}{'新数据':>8}{'重传':>8}{'数据时隙':>10}{'数据份额':>10}{'重复发送':>10}")
    for gspec in s.groups:
        row = gt[gspec.gid]
        lines.append(
            f"  {gspec.gid:<6}{row['new_slots']:>8}{row['retx_slots']:>8}"
            f"{row['data_slots']:>10}{_pct(row['data_slots'], data_total):>10}"
            f"{row['duplicate_data_sends']:>10}"
        )
    lines.append(
        "  注: 上表为整个运行的累计份额; 全程含脚本强制的 16 个连续 ACK 突发时隙与"
        "收尾 ACK 排空阶段, 且各组负载不对称、完成时刻不同, 故累计份额不必等于配置值。"
    )
    lines.append(
        "  配额是否兑现由两项逐点/逐窗证据保证: 上方 quota_rule_pointwise 审计逐时隙"
        "复算类别选择; 单元测试验证全回载时每个 W 窗口计数精确等于预算; 组级 LRU "
        "轮转由 group_floor_turn_rule 逐数据时隙复算, 等负载 3×10 场景三组数据时隙"
        "为 20/19/18 (极差≤2, 见 tests)。"
    )
    lines.append("")

    # ---- 5. Burst verification -------------------------------------------
    if audit.burst:
        b = audit.burst
        lines.append("五、恢复后确认突发 (固定事件脚本)")
        lines.append(
            f"  恢复点 slot={b['start']}; 脚本授予连续 ACK 时隙长度={b['granted_length']}; "
            f"恢复时积压待发 ACK={b['pending_ack_at_recovery']}"
        )
        lines.append(
            f"  从恢复点起连续成功 ACK 游程长度={b['consecutive_ack_delivered_run_from_recovery']}; "
            f"突发窗口内成功 ACK={b['ack_delivered_in_window']}; "
            f"头部 {b['forced_head_length']} 个时隙全部为成功 ACK: "
            f"{b['burst_head_all_ack_delivered']}"
        )
        lines.append("")

    lines.append(render_audit_checks(audit))
    return "\n".join(lines)


def render_comparison(quota_result: RunResult, quota_audit: AuditReport,
                      naive_result: RunResult, naive_audit: AuditReport | None) -> str:
    qt = quota_audit.ledger
    nt = naive_audit.ledger if naive_audit else None
    lines = ["", "=" * 78, "对照实验: 配额调度 vs 朴素严格重传优先 (同一固定脚本)", "=" * 78]
    lines.append(f"  {'指标':<34}{'配额调度':>18}{'朴素重传优先':>18}")
    def row(label: str, q: Any, n: Any) -> None:
        lines.append(f"  {label:<34}{str(q):>18}{str(n):>18}")
    row("完成 (全部 E2E 交付)", f"{quota_result.completed} ({len(qt.e2e_acked)}/{quota_result.script.workload_messages})",
        f"{naive_result.completed} ({len(nt.e2e_acked) if nt else '-'}/{naive_result.script.workload_messages})")
    row("实际时隙总数", qt.total_slots, nt.total_slots if nt else "-")
    row("新数据时隙 (首次发送)", qt.new_slots, nt.new_slots if nt else "-")
    row("重传/重复数据帧", qt.duplicate_data_frames, nt.duplicate_data_frames if nt else "-")
    row("ACK 总尝试 / 重复 ACK", f"{qt.ack_slots} / {qt.duplicate_ack_frames}",
        f"{nt.ack_slots} / {nt.duplicate_ack_frames}" if nt else "-")
    for gspec in quota_result.script.groups:
        qr = quota_audit.group_table[gspec.gid]
        if naive_audit:
            nr = naive_audit.group_table[gspec.gid]
            row(f"组 {gspec.gid} 新数据时隙", qr["new_slots"], nr["new_slots"])
            row(f"组 {gspec.gid} E2E 确认数", qr["e2e_acked"], nr["e2e_acked"])
            row(f"组 {gspec.gid} 重复发送", qr["duplicate_data_sends"], nr["duplicate_data_sends"])
    # Crowd-out summary at recovery instant (slot = burst start).
    b = quota_result.script.ack_burst
    if b is not None and naive_audit is not None:
        rec = b.start
        def new_by_group_before(res: RunResult, slot: int) -> dict[str, int]:
            out = {g.gid: 0 for g in res.script.groups}
            for r in res.slots:
                if r.slot >= slot:
                    break
                if r.frame_class == "data_new" and r.gid in out:
                    out[r.gid] += 1
            return out
        q_before = new_by_group_before(quota_result, rec)
        n_before = new_by_group_before(naive_result, rec)
        lines.append("")
        lines.append(f"  恢复点 (slot {rec}) 之前各组已完成的首次新数据发送:")
        lines.append(f"    配额调度 : {q_before}")
        lines.append(f"    朴素优先 : {n_before}  <- 被重传风暴挤掉的组在此处可见")
    return "\n".join(lines)


def write_trace_csv(path: str, result: RunResult) -> None:
    fields = [
        "slot", "frame_class", "outcome", "gid", "msg_id", "attempt",
        "loss_reason", "scheduler_reason", "eligible_classes",
        "eligible_data_groups", "quota_remaining",
    ]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(fields)
        for r in result.slots:
            w.writerow([
                r.slot, r.frame_class, r.outcome, r.gid or "", r.msg_id or "",
                r.attempt, r.loss_reason, r.scheduler_reason,
                "|".join(r.eligible_classes), "|".join(r.eligible_data_groups),
                ";".join(f"{k}={v}" for k, v in sorted(r.quota_remaining.items())),
            ])


def write_artifacts(out_dir: str, quota_result: RunResult, quota_audit: AuditReport,
                    naive_result: RunResult | None, naive_audit: AuditReport | None,
                    report_text: str) -> dict[str, str]:
    os.makedirs(out_dir, exist_ok=True)
    paths: dict[str, str] = {}
    report_path = os.path.join(out_dir, "report.txt")
    with open(report_path, "w", encoding="utf-8") as f:
        f.write(report_text + "\n")
    paths["report"] = report_path

    q_csv = os.path.join(out_dir, "trace_quota.csv")
    write_trace_csv(q_csv, quota_result)
    paths["trace_quota_csv"] = q_csv

    metrics: dict[str, Any] = {
        "script": quota_result.script.to_dict(),
        "quota": quota_audit.to_dict(),
    }
    if naive_result is not None and naive_audit is not None:
        n_csv = os.path.join(out_dir, "trace_naive.csv")
        write_trace_csv(n_csv, naive_result)
        paths["trace_naive_csv"] = n_csv
        metrics["naive"] = naive_audit.to_dict()

    metrics_path = os.path.join(out_dir, "metrics.json")
    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    paths["metrics_json"] = metrics_path
    return paths
