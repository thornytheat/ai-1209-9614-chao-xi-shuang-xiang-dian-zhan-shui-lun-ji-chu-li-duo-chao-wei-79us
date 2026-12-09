"""Authoritative re-verification and repair engine.

The engine is the single place where a retraction / backfill / version move is turned back
into the station's *full valid result*:

* valid records are re-parsed, causal-cut and de-duplicated by canonical identity, and
  records belonging to retracted/quarantined shards are excluded;
* the affected tide-segment closure and repair granularity are judged by :mod:`scope`;
* per-phase reductions are re-folded (from supplied records) or replayed from the WAL's
  directional reduction rows (ledger-only retraction), and the bidirectional efficiency
  weights are rebuilt deterministically from a clean baseline;
* the generation snapshot, efficiency checkpoint, alert corrections and run evidence are
  committed in one ``BEGIN IMMEDIATE`` transaction;
* reruns with the same idempotency key return the stored report and never mutate again.

The rebuild is always O(N) over the valid set and streams through the existing Decimal
accumulators; memory is measured with ``tracemalloc`` and checked against production caps.
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
import time
import tracemalloc
import uuid
from typing import Any, Mapping, Sequence

from tidal_turbine_revert.cavitation_drift_gate.contracts import CavitationPolicy
from tidal_turbine_revert.cavitation_drift_gate.service import (
    assess_drift_and_fence,
    attenuate_cavitation_outliers,
    create_version_fence,
)
from tidal_turbine_revert.ebb_flood_stepper.contracts import StepperConfig
from tidal_turbine_revert.ebb_flood_stepper.service import init_model_state, step_bidirectional_efficiency
from tidal_turbine_revert.runner_power_sum.service import (
    accumulator_to_summary,
    empty_accumulator,
    fold_masked_samples,
    fold_shards_tree,
    merge_accumulators,
)
from tidal_turbine_revert.slack_tide_mask.service import apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord
from tidal_turbine_revert.sluice_head_feed.service import (
    ingest_telemetry_batch,
    slice_by_tidal_phase,
)
from tidal_turbine_revert.tidal_wal_ledger.contracts import (
    LedgerNotFoundError,
    StaleVersionRejectedError,
)

from .alerts import alert_from_assessment, reconcile_alert_ledger
from .contracts import (
    PHASE_RANK,
    TRIGGER_MANUAL,
    RepairLimits,
    ReconciliationError,
    RepairLimitExceeded,
    ShardNode,
    canonical_json_digest,
)
from .scope import ScopeInput, build_affected_scope, merge_nodes, plan_repair_granularity

_NOW_MS = lambda: int(time.time() * 1000)


def phase_reduction_meta(
    records: Sequence[TurbineTelemetryRecord], policy: CavitationPolicy,
) -> dict[str, Any]:
    """Capture the per-phase counters needed to re-derive drift conclusions without raw rows."""
    ts_values = [int(r.ts_ms) for r in records]
    active_like = [
        r for r in records
        if r.status == "active" and r.tidal_phase != "slack" and r.unit_weight > 0.0
    ]
    cav_rows = sum(1 for r in active_like if r.cavitation_index > policy.cavitation_limit)
    max_cav = max((float(r.cavitation_index) for r in active_like), default=0.0)
    outlier_units = sorted({
        r.unit_id for r in active_like if r.cavitation_index > policy.cavitation_limit
    })
    return {
        "ts_min_ms": min(ts_values) if ts_values else None,
        "ts_max_ms": max(ts_values) if ts_values else None,
        "active_rows": len(active_like),
        "cavitation_rows": cav_rows,
        "max_cavitation_index": round(max_cav, 6),
        "outlier_units": outlier_units,
        "record_count": len(records),
    }


class ReconciliationEngine:
    """Stateless-over-requests repair orchestrator backed by :class:`TidalWalLedger`."""

    def __init__(
        self,
        ledger: Any,
        stepper_config: StepperConfig | None = None,
        policy: CavitationPolicy | None = None,
        limits: RepairLimits | None = None,
    ) -> None:
        self._ledger = ledger
        self._cfg = stepper_config or StepperConfig()
        self._policy = policy or CavitationPolicy()
        self._limits = limits or RepairLimits()

    # ------------------------------------------------------------------ public API

    def preview_scope(
        self,
        records: Sequence[TurbineTelemetryRecord | Mapping[str, Any]] | None = None,
        *,
        trigger_type: str = "manual_reconcile",
        trigger_shard_id: str | None = None,
        trigger_ref: str | None = None,
        trigger_refs: Sequence[str] | None = None,
        scope: str = "auto",
        granularity: str | None = None,
        deadline_ms: float | None = None,
        max_peak_kib: float | None = None,
        segment_gap_ms: int | None = None,
        cutoff_ts_ms: int | None = None,
    ) -> dict[str, Any]:
        """Judge the affected closure and granularity plan without mutating the ledger.

        This is the scheduler-facing decision view: it reuses the same topology and planner
        as a real repair but performs no rebuild, metering or persistence.
        """
        limits = self._limits.overrides(
            deadline_ms=deadline_ms, max_peak_kib=max_peak_kib, segment_gap_ms=segment_gap_ms,
        )
        snap = self._ledger.get_active_snapshot()
        refs = self._collect_refs(trigger_shard_id, trigger_ref, trigger_refs)
        valid_records: list[TurbineTelemetryRecord] = []
        if records is not None:
            intake = ingest_telemetry_batch(records, cutoff_ts_ms=cutoff_ts_ms)
            seen: dict[tuple[Any, ...], TurbineTelemetryRecord] = {}
            for rec in intake.accepted:
                seen.setdefault(rec.canonical_key(), rec)
            invalid_labels = set(snap.quarantined_shards)
            for row in self._ledger.list_shard_commit_scope(snap.active_rule.rule_version):
                if str(row["status"]) != "COMMITTED":
                    invalid_labels.add(str(row["shard_id"]))
                    invalid_labels.update(str(s) for s in row["accumulator"].shard_ids)
            valid_records = [rec for rec in seen.values() if rec.shard_id not in invalid_labels]
        commit_rows = self._ledger.list_shard_commit_scope(snap.active_rule.rule_version)
        topology_rows = self._ledger.list_phase_reductions(snap.active_rule.rule_version, status=None)
        nodes = self._build_nodes(valid_records, commit_rows, topology_rows)
        all_nodes = merge_nodes(nodes)
        affected = build_affected_scope(
            ScopeInput(trigger_type=trigger_type, trigger_refs=tuple(refs),
                       nodes=nodes, scope_mode=scope),
            limits,
        )
        plan = plan_repair_granularity(
            affected, all_nodes=all_nodes, limits=limits,
            requested=granularity or (scope if scope in {"shard", "segment", "phase", "station"} else None),
        )
        return {"scope": affected.to_dict(), "plan": plan.to_dict(),
                "active_rule_version": snap.active_rule.rule_version, "lock_rev": snap.lock_rev}

    def reconcile(
        self,
        records: Sequence[TurbineTelemetryRecord | Mapping[str, Any]] | None = None,
        *,
        trigger_type: str = TRIGGER_MANUAL,
        trigger_shard_id: str | None = None,
        trigger_refs: Sequence[str] | None = None,
        trigger_ref: str | None = None,
        scope: str = "auto",
        granularity: str | None = None,
        deadline_ms: float | None = None,
        max_peak_kib: float | None = None,
        segment_gap_ms: int | None = None,
        idempotency_key: str | None = None,
        expected_lock_rev: int | None = None,
        cutoff_ts_ms: int | None = None,
        reason: str = "reconcile_valid_records",
        enforce_limits: bool = False,
    ) -> dict[str, Any]:
        """Re-verify the active version's valid records and rebuild output, weights and alerts."""
        limits = self._limits.overrides(
            deadline_ms=deadline_ms, max_peak_kib=max_peak_kib, segment_gap_ms=segment_gap_ms,
        )
        snap = self._ledger.get_active_snapshot()
        rule = snap.active_rule

        if idempotency_key:
            prior = self._ledger.get_reconciliation_run_by_key(idempotency_key)
            if prior is not None:
                report = dict(prior["report"])
                report["deduplicated"] = True
                report["idempotency_replay"] = True
                return report

        refs = self._collect_refs(trigger_shard_id, trigger_ref, trigger_refs)
        run_id = self._run_id(idempotency_key)
        now_ms = _NOW_MS()

        bundle = self._compute_repair(
            rule=rule,
            fence_version=rule.rule_version,
            fence_rev=snap.lock_rev,
            fenced_versions=tuple(snap.fenced_versions),
            quarantined_shards=tuple(snap.quarantined_shards),
            existing_alerts=self._ledger.list_alerts(limit=10000),
            commit_rows=self._ledger.list_shard_commit_scope(rule.rule_version),
            phase_rows=self._ledger.list_phase_reductions(rule.rule_version, status="COMMITTED"),
            topology_phase_rows=self._ledger.list_phase_reductions(rule.rule_version, status=None),
            records=records,
            trigger_type=trigger_type,
            trigger_refs=refs,
            scope_mode=scope,
            granularity=granularity or (scope if scope in {"shard", "segment", "phase", "station"} else None),
            cutoff_ts_ms=cutoff_ts_ms,
            reason=reason,
            limits=limits,
            run_id=run_id,
            now_ms=now_ms,
            active=True,
            projected_rev=snap.lock_rev + 1,
            meta_rev=snap.lock_rev,
        )

        report = self._build_report_dict(
            run_id=run_id, idempotency_key=idempotency_key, dedup=False, status="repaired",
            trigger_type=trigger_type, refs=refs, reason=reason, limits=limits,
            bundle=bundle, before={
                "lock_rev": snap.lock_rev,
                "model_state": snap.model_state.to_dict(),
                "generation_snapshot": snap.generation_snapshot,
                "open_alert_count": snap.open_alert_count,
            },
            after_lock_rev=snap.lock_rev + 1,
        )

        if enforce_limits and not report["within_limits"]:
            raise RepairLimitExceeded(
                f"repair breached production limits: elapsed={report['elapsed_ms']}ms "
                f"(budget {limits.deadline_ms}ms), peak={report['peak_kib']}KiB "
                f"(cap {limits.max_peak_kib}KiB)"
            )

        outcome = self._ledger.commit_active_reconciliation(
            report=report, run_id=run_id, idempotency_key=idempotency_key,
            trigger_type=trigger_type, trigger_ref=",".join(refs),
            rule_version=rule.rule_version, expected_lock_rev=expected_lock_rev,
            rebuilt_state=bundle["rebuilt_state"], full_summary=bundle["full_summary"],
            phase_summaries=bundle["phase_summaries"], scope=bundle["scope"].to_dict(),
            plan=bundle["plan"].to_dict(), output_totals=bundle["output_totals"],
            record_count=bundle["counts"]["rebuilt_record_count"],
            shard_count=len(bundle["full_summary"].shard_ids),
            digest=bundle["evidence_digest"],
            alert_upserts=[a.to_row() for a in bundle["alert_upserts"]],
            alert_corrections=[c.to_dict() for c in bundle["alert_corrections"]],
        )
        if outcome.get("deduplicated"):
            stored = dict(outcome["report"])
            stored["deduplicated"] = True
            return stored
        report["after"]["lock_rev"] = outcome["lock_rev"]
        report["after"]["generation_snapshot_id"] = outcome["snapshot_id"]
        report["run_id"] = outcome["run_id"]
        return report

    def rebuild_version(
        self,
        rule_version: str,
        *,
        idempotency_key: str | None = None,
        trigger_type: str = "cross_version_backfill",
        trigger_ref: str | None = None,
        scope: str = "station",
        reason: str = "rebuild_historical_version_after_backfill",
    ) -> dict[str, Any]:
        """Rebuild a non-active (historical, non-fenced) version from its committed reductions.

        Used after a cross-version backfill routed to its own calibration version; the active
        pointer and the active model/snapshot are never touched.
        """
        limits = self._limits
        rule = self._ledger.get_rule_version(rule_version)
        if rule is None:
            raise LedgerNotFoundError(f"rule_version not found: {rule_version}")
        if not rule.is_active:
            raise StaleVersionRejectedError(f"cannot rebuild fenced rule_version: {rule_version}")
        snap = self._ledger.get_active_snapshot()

        if idempotency_key:
            prior = self._ledger.get_reconciliation_run_by_key(idempotency_key)
            if prior is not None:
                report = dict(prior["report"])
                report["deduplicated"] = True
                report["idempotency_replay"] = True
                return report

        run_id = self._run_id(idempotency_key or f"version:{rule_version}:{trigger_ref or 'full'}")
        now_ms = _NOW_MS()
        refs = (trigger_ref,) if trigger_ref else (rule_version,)
        prior_state = self._ledger.get_clean_model_state(rule_version)
        prior_snapshot = self._ledger.get_latest_generation_snapshot(rule_version)

        bundle = self._compute_repair(
            rule=rule,
            fence_version=rule_version,
            fence_rev=snap.lock_rev,
            fenced_versions=tuple(snap.fenced_versions),
            quarantined_shards=tuple(snap.quarantined_shards),
            existing_alerts=self._ledger.list_alerts(rule_version=rule_version, limit=10000),
            commit_rows=self._ledger.list_shard_commit_scope(rule_version),
            phase_rows=self._ledger.list_phase_reductions(rule_version, status="COMMITTED"),
            topology_phase_rows=self._ledger.list_phase_reductions(rule_version, status=None),
            records=None,
            trigger_type=trigger_type,
            trigger_refs=refs,
            scope_mode=scope,
            granularity="station",
            cutoff_ts_ms=None,
            reason=reason,
            limits=limits,
            run_id=run_id,
            now_ms=now_ms,
            active=False,
            projected_rev=snap.lock_rev,
            meta_rev=snap.lock_rev,
        )
        report = self._build_report_dict(
            run_id=run_id, idempotency_key=idempotency_key, dedup=False, status="rebuilt_version",
            trigger_type=trigger_type, refs=refs, reason=reason, limits=limits,
            bundle=bundle, before={
                "lock_rev": snap.lock_rev,
                "model_state": prior_state.to_dict(),
                "generation_snapshot": prior_snapshot,
            },
            after_lock_rev=snap.lock_rev,
        )
        outcome = self._ledger.commit_version_rebuild(
            report=report, run_id=run_id, idempotency_key=idempotency_key,
            trigger_type=trigger_type, trigger_ref=",".join(refs), rule_version=rule_version,
            expected_lock_rev=None,
            rebuilt_state=bundle["rebuilt_state"], full_summary=bundle["full_summary"],
            phase_summaries=bundle["phase_summaries"], scope=bundle["scope"].to_dict(),
            plan=bundle["plan"].to_dict(), output_totals=bundle["output_totals"],
            record_count=bundle["counts"]["rebuilt_record_count"],
            shard_count=len(bundle["full_summary"].shard_ids),
            digest=bundle["evidence_digest"],
            alert_upserts=[a.to_row() for a in bundle["alert_upserts"]],
            alert_corrections=[c.to_dict() for c in bundle["alert_corrections"]],
        )
        if outcome.get("deduplicated"):
            stored = dict(outcome["report"])
            stored["deduplicated"] = True
            return stored
        report["after"]["lock_rev"] = outcome["lock_rev"]
        report["after"]["generation_snapshot_id"] = outcome["snapshot_id"]
        report["run_id"] = outcome["run_id"]
        return report

    # ------------------------------------------------------------- core computation

    def _compute_repair(
        self,
        *,
        rule: Any,
        fence_version: str,
        fence_rev: int,
        fenced_versions: Sequence[str],
        quarantined_shards: Sequence[str],
        existing_alerts: Sequence[Any],
        commit_rows: Sequence[Mapping[str, Any]],
        phase_rows: Sequence[Mapping[str, Any]],
        records: Sequence[TurbineTelemetryRecord | Mapping[str, Any]] | None,
        trigger_type: str,
        trigger_refs: Sequence[str],
        scope_mode: str,
        granularity: str | None,
        cutoff_ts_ms: int | None,
        reason: str,
        limits: RepairLimits,
        run_id: str,
        now_ms: int,
        active: bool,
        projected_rev: int,
        meta_rev: int,
        topology_phase_rows: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        # Each repair gets a clean tracing window even if a prior run raised mid-metering.
        if tracemalloc.is_tracing():
            tracemalloc.stop()
        tracemalloc.start()
        t0 = time.perf_counter()
        counts: dict[str, int] = {
            "commit_rows": len(commit_rows), "phase_rows": len(phase_rows),
            "input_records": 0, "parsed_accepted": 0, "duplicate_records_skipped": 0,
            "conflicting_duplicates": 0, "excluded_invalid_shard": 0,
            "future_quarantined": 0, "malformed_rejected": 0, "valid_records": 0,
        }

        fence = create_version_fence(fence_version, fence_rev, fenced_versions, quarantined_shards)

        # ---- Re-verify the valid record set (record-sourced repair only) ----
        valid_records: list[TurbineTelemetryRecord] = []
        if records is not None:
            counts["input_records"] = len(records)
            intake = ingest_telemetry_batch(records, cutoff_ts_ms=cutoff_ts_ms)
            counts["parsed_accepted"] = intake.accepted_count()
            counts["future_quarantined"] = intake.quarantine_count()
            counts["malformed_rejected"] = intake.rejected_count()

            seen: dict[tuple[Any, ...], TurbineTelemetryRecord] = {}
            for rec in intake.accepted:  # already in canonical order
                key = rec.canonical_key()
                prior = seen.get(key)
                if prior is not None:
                    if prior.to_dict() != rec.to_dict():
                        counts["conflicting_duplicates"] += 1
                        tracemalloc.stop()
                        raise ReconciliationError(
                            f"conflicting duplicate telemetry at canonical key {key}; "
                            "rerun must not merge two different payloads"
                        )
                    counts["duplicate_records_skipped"] += 1
                    continue
                seen[key] = rec

            invalid_labels = set(quarantined_shards)
            for row in commit_rows:
                if str(row["status"]) != "COMMITTED":
                    invalid_labels.add(str(row["shard_id"]))
                    invalid_labels.update(str(s) for s in row["accumulator"].shard_ids)

            for rec in seen.values():
                if rec.shard_id in invalid_labels:
                    counts["excluded_invalid_shard"] += 1
                    continue
                valid_records.append(rec)
            counts["valid_records"] = len(valid_records)

        # ---- Build the scope graph from records + ledger topology ----
        # Topology uses ALL phase rows (including the just-retracted trigger commit) so the
        # seed node keeps its time bounds; only COMMITTED rows feed the rebuild below.
        topology_rows = topology_phase_rows if topology_phase_rows is not None else phase_rows
        nodes = self._build_nodes(valid_records, commit_rows, topology_rows)
        all_nodes = merge_nodes(nodes)
        scope = build_affected_scope(
            ScopeInput(trigger_type=trigger_type, trigger_refs=tuple(trigger_refs),
                       nodes=nodes, scope_mode=scope_mode),
            limits,
        )
        plan = plan_repair_granularity(scope, all_nodes=all_nodes, limits=limits, requested=granularity)

        # ---- Canonical rebuild of per-phase reductions + weight replay ----
        reductions: list[dict[str, Any]] = []
        if records is not None:
            attenuated, outlier_units = attenuate_cavitation_outliers(
                valid_records, rule.cavitation_limit,
            )
            for phase in ("ebb", "flood"):
                phase_recs = slice_by_tidal_phase(attenuated, phase)
                if not phase_recs:
                    continue
                mask_report = apply_slack_tide_mask(phase_recs, rule)
                acc = fold_masked_samples(
                    mask_report.samples, rule_version=rule.rule_version, tidal_phase=phase,
                )
                summary = accumulator_to_summary(acc, variance_floor=rule.variance_floor)
                meta = phase_reduction_meta(phase_recs, self._policy)
                meta["attenuated_outlier_units"] = outlier_units
                reductions.append({
                    "phase": phase, "acc": acc, "summary": summary,
                    "records": phase_recs, "meta": meta,
                    "order_key": (PHASE_RANK[phase], meta["ts_min_ms"] or 0,
                                  summary.shard_ids[0] if summary.shard_ids else ""),
                })
            reductions.sort(key=lambda item: item["order_key"])
            if reductions:
                combined_acc = fold_shards_tree(
                    [item["acc"] for item in reductions], rule_version=rule.rule_version,
                )
            else:
                combined_acc = fold_masked_samples(
                    apply_slack_tide_mask(attenuated, rule).samples,
                    rule_version=rule.rule_version,
                )
        else:
            for row in phase_rows:  # canonical commit_id / phase order from the ledger
                reductions.append({
                    "phase": str(row["phase"]), "acc": row["accumulator"],
                    "summary": row["summary"], "records": (), "meta": dict(row.get("meta") or {}),
                    "order_key": (int(row["commit_id"]), PHASE_RANK.get(str(row["phase"]), 9)),
                })
            combined_acc = fold_shards_tree(
                [item["acc"] for item in reductions], rule_version=rule.rule_version,
            ) if reductions else empty_accumulator(rule.rule_version, "all")

        full_summary = accumulator_to_summary(combined_acc, variance_floor=rule.variance_floor)

        phase_aggs: dict[str, Any] = {}
        for item in reductions:
            phase = item["phase"]
            if phase not in phase_aggs:
                phase_aggs[phase] = empty_accumulator(rule.rule_version, phase)
            phase_aggs[phase] = merge_accumulators(phase_aggs[phase], item["acc"])
        phase_summaries = [
            accumulator_to_summary(phase_aggs[phase], variance_floor=rule.variance_floor)
            for phase in ("ebb", "flood", "slack", "all") if phase in phase_aggs
        ]

        # ---- Deterministic efficiency replay + fresh drift conclusions ----
        current_state = init_model_state(rule.rule_version, meta_rev)
        desired_alerts = []
        step_trace: list[dict[str, Any]] = []
        for item in reductions:
            assessment = assess_drift_and_fence(
                item["records"], item["summary"], current_state, fence, self._policy,
                metrics=item["meta"] or None,
            )
            alert = alert_from_assessment(
                assessment, rev=projected_rev, now_ms=now_ms, phase=item["phase"],
                reconciliation_id=run_id, shard_ids=item["summary"].shard_ids,
            )
            if alert is not None:
                desired_alerts.append(alert)
            outcome = step_bidirectional_efficiency(current_state, item["summary"], self._cfg)
            current_state = outcome.next_state
            step_trace.append({
                "phase": item["phase"],
                "active_count": item["summary"].active_count,
                "power_mean": round(item["summary"].power_mean, 6),
                "prediction_mw": round(outcome.prediction_mw, 6),
                "residual_mw": round(outcome.residual_mw, 6),
                "effective_lr": round(outcome.effective_lr, 8),
                "skipped_reason": outcome.skipped_reason,
                "assessment_passed": assessment.passed,
                "assessment_reasons": list(assessment.reasons),
            })
        rebuilt_state = current_state

        # ---- Synchronous alert correction plan ----
        full_corpus = plan.selected_granularity == "station"
        alert_upserts, alert_corrections, projected_open = reconcile_alert_ledger(
            existing_alerts, desired_alerts,
            scope_shard_ids=scope.shard_ids,
            active_rule_version=rule.rule_version if active else fence_version,
            fenced_versions=tuple(fenced_versions),
            full_corpus=full_corpus,
            run_id=run_id, rev=projected_rev, now_ms=now_ms,
        )

        # ---- Resource metering ----
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        peak_kib = peak_bytes / 1024.0
        within_time = elapsed_ms <= limits.deadline_ms
        within_memory = peak_kib <= limits.max_peak_kib

        weighted_power_sum = float(Decimal(str(combined_acc.power_sum_dec)))
        # Number of telemetry samples represented by the rebuilt reductions (ledger-only
        # replays have no raw record list, so derive it from the accumulator counts).
        rebuilt_record_count = sum(
            int(item["acc"].active_count) + int(item["acc"].masked_count) for item in reductions
        )
        if records is not None:
            rebuilt_record_count = int(counts["valid_records"])
        output_totals = {
            "total_weight": round(full_summary.total_weight, 9),
            "weighted_power_sum_mw": round(weighted_power_sum, 6),
            "power_mean_mw": round(full_summary.power_mean, 9),
            "net_head_mean_m": round(full_summary.net_head_mean, 9),
            "active_count": int(full_summary.active_count),
            "masked_count": int(full_summary.masked_count),
            "record_count": int(rebuilt_record_count),
            "shard_count": len(full_summary.shard_ids),
        }

        evidence_digest = canonical_json_digest({
            "rule_version": rule.rule_version,
            "summary": full_summary.to_dict(),
            "state": rebuilt_state.to_dict(),
            "scope_shard_ids": list(scope.shard_ids),
            "counts": counts,
            "desired_alert_keys": sorted(a.alert_key for a in desired_alerts),
            "corrected_alert_keys": sorted(c.alert_key for c in alert_corrections),
        })

        evidence = [
            {"kind": "valid_record_reverification", "counts": dict(counts)},
            {"kind": "scope_decision", "segment_keys": list(scope.segment_keys),
             "shard_ids": list(scope.shard_ids), "closure_reasons": list(scope.closure_reasons),
             "granularity": plan.selected_granularity, "selection_reason": plan.selection_reason},
            {"kind": "canonical_rebuild", "replay_steps": len(step_trace),
             "combined_shard_ids": list(full_summary.shard_ids), "digest": evidence_digest},
            {"kind": "alert_correction",
             "raised_or_reconfirmed": [a.alert_key for a in alert_upserts],
             "corrected": [c.to_dict() for c in alert_corrections],
             "open_after": [a.alert_key for a in projected_open]},
            {"kind": "resource_guard", "elapsed_ms": round(elapsed_ms, 3), "peak_kib": round(peak_kib, 2),
             "deadline_ms": limits.deadline_ms, "max_peak_kib": limits.max_peak_kib,
             "within_time_limit": within_time, "within_memory_limit": within_memory},
            {"kind": "version_isolation", "target_rule_version": rule.rule_version,
             "active_repair": active, "fenced_versions": list(fenced_versions),
             "reason": reason},
        ]

        return {
            "counts": counts | {"rebuilt_record_count": int(rebuilt_record_count)},
            "scope": scope,
            "plan": plan,
            "full_summary": full_summary,
            "phase_summaries": phase_summaries,
            "rebuilt_state": rebuilt_state,
            "output_totals": output_totals,
            "step_trace": step_trace,
            "desired_alerts": desired_alerts,
            "alert_upserts": alert_upserts,
            "alert_corrections": alert_corrections,
            "projected_open": projected_open,
            "elapsed_ms": elapsed_ms,
            "peak_kib": peak_kib,
            "within_time": within_time,
            "within_memory": within_memory,
            "evidence": evidence,
            "evidence_digest": evidence_digest,
        }

    # ------------------------------------------------------------------ helpers

    def _build_nodes(
        self,
        valid_records: Sequence[TurbineTelemetryRecord],
        commit_rows: Sequence[Mapping[str, Any]],
        phase_rows: Sequence[Mapping[str, Any]],
    ) -> list[Any]:
        nodes: list[Any] = []

        record_groups: dict[str, list[TurbineTelemetryRecord]] = defaultdict(list)
        for rec in valid_records:
            record_groups[rec.shard_id].append(rec)
        for shard_id, recs in sorted(record_groups.items()):
            phases = tuple(sorted({r.tidal_phase for r in recs}, key=lambda p: PHASE_RANK.get(p, 9)))
            nodes.append(ShardNode(
                shard_id=shard_id, phases=phases,
                ts_min=min(int(r.ts_ms) for r in recs), ts_max=max(int(r.ts_ms) for r in recs),
                unit_ids=tuple(sorted({r.unit_id for r in recs})), record_count=len(recs),
                sources=("records",),
            ))

        commit_phases: dict[int, list[str]] = defaultdict(list)
        commit_ts: dict[int, list[int]] = defaultdict(list)
        for row in phase_rows:
            cid = int(row["commit_id"])
            commit_phases[cid].append(str(row["phase"]))
            meta = dict(row.get("meta") or {})
            if meta.get("ts_min_ms") is not None:
                commit_ts[cid].append(int(meta["ts_min_ms"]))
            if meta.get("ts_max_ms") is not None:
                commit_ts[cid].append(int(meta["ts_max_ms"]))

        for row in commit_rows:
            cid = int(row["commit_id"])
            acc = row["accumulator"]
            ts_values = commit_ts.get(cid, [])
            nodes.append(ShardNode(
                shard_id=str(row["shard_id"]),
                phases=tuple(sorted(set(commit_phases.get(cid, [acc.tidal_phase])),
                                     key=lambda p: PHASE_RANK.get(p, 9))),
                ts_min=min(ts_values) if ts_values else None,
                ts_max=max(ts_values) if ts_values else None,
                record_count=int(acc.active_count) + int(acc.masked_count),
                commit_ids=(cid,),
                inner_shard_ids=tuple(acc.shard_ids),
                sources=("ledger_commit",),
            ))

        inner_meta: dict[str, dict[str, Any]] = {}
        for row in phase_rows:
            acc = row["accumulator"]
            meta = dict(row.get("meta") or {})
            for sid in acc.shard_ids:
                entry = inner_meta.setdefault(sid, {
                    "phases": set(), "count": 0, "ts_min": None, "ts_max": None,
                })
                entry["phases"].add(str(row["phase"]))
                entry["count"] += int(acc.active_count) + int(acc.masked_count)
                if meta.get("ts_min_ms") is not None:
                    entry["ts_min"] = meta["ts_min_ms"] if entry["ts_min"] is None else min(entry["ts_min"], int(meta["ts_min_ms"]))
                if meta.get("ts_max_ms") is not None:
                    entry["ts_max"] = meta["ts_max_ms"] if entry["ts_max"] is None else max(entry["ts_max"], int(meta["ts_max_ms"]))

        known = {node.shard_id for node in nodes}
        for sid, entry in sorted(inner_meta.items()):
            if sid in known:
                continue
            nodes.append(ShardNode(
                shard_id=sid,
                phases=tuple(sorted(entry["phases"], key=lambda p: PHASE_RANK.get(p, 9))),
                ts_min=entry["ts_min"], ts_max=entry["ts_max"],
                record_count=entry["count"], sources=("phase_reduction",),
            ))
        return nodes

    def _build_report_dict(
        self,
        *,
        run_id: str,
        idempotency_key: str | None,
        dedup: bool,
        status: str,
        trigger_type: str,
        refs: Sequence[str],
        reason: str,
        limits: RepairLimits,
        bundle: Mapping[str, Any],
        before: Mapping[str, Any],
        after_lock_rev: int,
    ) -> dict[str, Any]:
        within = bool(bundle["within_time"] and bundle["within_memory"])
        corrected = bundle["alert_corrections"]
        upserts = bundle["alert_upserts"]
        projected_open = bundle["projected_open"]
        return {
            "run_id": run_id,
            "idempotency_key": idempotency_key,
            "deduplicated": dedup,
            "status": status if within else "completed_with_limit_warning",
            "trigger": {"type": trigger_type, "refs": list(refs), "reason": reason},
            "scope": bundle["scope"].to_dict(),
            "plan": bundle["plan"].to_dict(),
            "limits": limits.to_dict(),
            "counts": dict(bundle["counts"]),
            "elapsed_ms": round(bundle["elapsed_ms"], 3),
            "peak_kib": round(bundle["peak_kib"], 2),
            "within_time_limit": bool(bundle["within_time"]),
            "within_memory_limit": bool(bundle["within_memory"]),
            "within_limits": within,
            "before": dict(before),
            "after": {
                "lock_rev": after_lock_rev,
                "rule_version": bundle["full_summary"].rule_version,
                "model_state": bundle["rebuilt_state"].to_dict(),
                "generation_snapshot": {
                    "rule_version": bundle["full_summary"].rule_version,
                    "granularity": bundle["plan"].selected_granularity,
                    "summary": bundle["full_summary"].to_dict(),
                    "phase_summaries": [s.to_dict() for s in bundle["phase_summaries"]],
                    "output_totals": dict(bundle["output_totals"]),
                    "digest": bundle["evidence_digest"],
                },
            },
            "summary": bundle["full_summary"].to_dict(),
            "phase_summaries": [s.to_dict() for s in bundle["phase_summaries"]],
            "output_totals": dict(bundle["output_totals"]),
            "step_trace": list(bundle["step_trace"]),
            "alerts": {
                "raised_or_reconfirmed": [a.to_row() for a in upserts],
                "corrected": [c.to_dict() for c in corrected],
                "current_open": [a.to_row() for a in projected_open],
                "raised_count": len(upserts),
                "corrected_count": len(corrected),
                "open_count": len(projected_open),
            },
            "evidence": list(bundle["evidence"]),
            "evidence_digest": bundle["evidence_digest"],
        }

    @staticmethod
    def _collect_refs(
        trigger_shard_id: str | None,
        trigger_ref: str | None,
        trigger_refs: Sequence[str] | None,
    ) -> tuple[str, ...]:
        refs: list[str] = []
        for value in (trigger_shard_id, trigger_ref):
            if value and str(value) not in refs:
                refs.append(str(value))
        for value in trigger_refs or ():
            if value and str(value) not in refs:
                refs.append(str(value))
        return tuple(refs)

    @staticmethod
    def _run_id(idempotency_key: str | None) -> str:
        if idempotency_key:
            return "rec-" + canonical_json_digest({"k": idempotency_key})[:16]
        return "rec-" + uuid.uuid4().hex[:16]
