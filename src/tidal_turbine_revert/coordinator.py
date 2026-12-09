from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Iterable, Mapping

from tidal_turbine_revert.cavitation_drift_gate.contracts import CavitationPolicy, VersionFenceState
from tidal_turbine_revert.cavitation_drift_gate.service import (
    assess_drift_and_fence,
    attenuate_cavitation_outliers,
    create_version_fence,
    record_rollback_fence,
)
from tidal_turbine_revert.ebb_flood_stepper.contracts import StepperConfig
from tidal_turbine_revert.ebb_flood_stepper.service import rebase_state_for_version, step_bidirectional_efficiency
from tidal_turbine_revert.head_revert_probe.service import (
    run_linear_bench_probe,
    verify_five_way_parity,
    verify_rollback_isolation,
)
from tidal_turbine_revert.reconciliation.alerts import alert_from_assessment, alert_from_blocked_version
from tidal_turbine_revert.reconciliation.contracts import RepairLimits
from tidal_turbine_revert.reconciliation.engine import ReconciliationEngine, phase_reduction_meta
from tidal_turbine_revert.reconciliation.workflow import run_repair_demo_workflow, run_repair_fuzz
from tidal_turbine_revert.runner_power_sum.service import (
    accumulator_to_summary,
    fold_masked_samples,
    fold_shards_tree,
)
from tidal_turbine_revert.slack_tide_mask.contracts import TideTableRule
from tidal_turbine_revert.slack_tide_mask.service import apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord
from tidal_turbine_revert.sluice_head_feed.service import (
    build_synthetic_tidal_stream,
    ingest_telemetry_batch,
    slice_by_tidal_phase,
)
from tidal_turbine_revert.tidal_wal_ledger.contracts import StaleVersionRejectedError
from tidal_turbine_revert.tidal_wal_ledger.service import TidalWalLedger


def load_station_defaults(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load station calibration defaults from config/defaults.json or return built-in defaults."""
    candidate = Path(config_path) if config_path else Path(__file__).resolve().parents[2] / "config" / "defaults.json"
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))
    return {
        "station_id": "TIDAL-BILATERAL-01", "default_rule_version": "tide-v1.0",
        "min_active_head_m": 1.15, "min_gate_opening_pct": 8.0, "ebb_head_scale": 1.0,
        "flood_head_scale": 0.94, "variance_floor": 1e-9, "gradient_clip_norm": 4.5,
        "base_learning_rate": 0.045, "phase_decay_gamma": 0.985, "l2_penalty": 0.002,
        "cavitation_index_limit": 0.72,
        "repair_deadline_ms": 5000.0, "repair_max_peak_kib": 262144,
        "tide_segment_gap_ms": 120000,
    }


class TidalStationCoordinator:
    """Coordinates telemetry intake, masking, cross-tide reduction, drift gating, and WAL rollback."""

    def __init__(self, ledger: TidalWalLedger, defaults: dict[str, Any]) -> None:
        self._ledger = ledger
        self._defaults = defaults
        default_rule = TideTableRule(
            rule_version=str(defaults.get("default_rule_version", "tide-v1.0")),
            lock_rev=1,
            ebb_head_scale=float(defaults.get("ebb_head_scale", 1.0)),
            flood_head_scale=float(defaults.get("flood_head_scale", 0.94)),
            min_active_head_m=float(defaults.get("min_active_head_m", 1.15)),
            min_gate_opening_pct=float(defaults.get("min_gate_opening_pct", 8.0)),
            cavitation_limit=float(defaults.get("cavitation_index_limit", 0.72)),
            variance_floor=float(defaults.get("variance_floor", 1e-9)),
        )
        snap = self._ledger.bootstrap_default_rule(default_rule)
        self._fence: VersionFenceState = create_version_fence(
            snap.active_rule.rule_version, snap.lock_rev, snap.fenced_versions, snap.quarantined_shards,
        )
        self._stepper_cfg = StepperConfig(
            base_lr=float(defaults.get("base_learning_rate", 0.045)),
            decay_gamma=float(defaults.get("phase_decay_gamma", 0.985)),
            l2_penalty=float(defaults.get("l2_penalty", 0.002)),
            clip_norm=float(defaults.get("gradient_clip_norm", 4.5)),
            variance_floor=float(defaults.get("variance_floor", 1e-9)),
        )
        self._policy = CavitationPolicy(cavitation_limit=float(defaults.get("cavitation_index_limit", 0.72)))
        self._repair_limits = RepairLimits.from_defaults(defaults)
        self._reconciler = ReconciliationEngine(
            self._ledger, stepper_config=self._stepper_cfg, policy=self._policy, limits=self._repair_limits,
        )

    @classmethod
    def from_defaults(cls, db_path: str | Path = ":memory:", config_path: str | Path | None = None) -> TidalStationCoordinator:
        return cls(TidalWalLedger(db_path), load_station_defaults(config_path))

    def close(self) -> None:
        self._ledger.close()

    def _sync_fence(self) -> None:
        snap = self._ledger.get_active_snapshot()
        self._fence = create_version_fence(
            snap.active_rule.rule_version, snap.lock_rev, snap.fenced_versions, snap.quarantined_shards,
        )

    def get_state(self) -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        self._sync_fence()
        return {
            "station_id": self._defaults.get("station_id", "TIDAL-BILATERAL-01"),
            "snapshot": snap.to_dict(),
            "fence": self._fence.to_dict(),
            "generation_snapshot": snap.generation_snapshot,
            "alerts": {
                "open_count": snap.open_alert_count,
                "open": self._ledger.list_alerts(status="OPEN", limit=20),
            },
            "repair_limits": self._repair_limits.to_dict(),
            "recent_repairs": self._ledger.list_reconciliation_run_summaries(limit=5),
            "recent_events": self._ledger.list_audit_events(limit=10),
        }

    def publish_rule(
        self,
        *,
        rule_version: str,
        ebb_head_scale: float = 1.0,
        flood_head_scale: float = 0.94,
        min_active_head_m: float = 1.15,
        min_gate_opening_pct: float = 8.0,
        cavitation_limit: float = 0.72,
        expected_lock_rev: int | None = None,
    ) -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        rule = TideTableRule(
            rule_version=rule_version, lock_rev=rev + 1,
            ebb_head_scale=ebb_head_scale, flood_head_scale=flood_head_scale,
            min_active_head_m=min_active_head_m, min_gate_opening_pct=min_gate_opening_pct,
            cavitation_limit=cavitation_limit, variance_floor=float(self._defaults.get("variance_floor", 1e-9)),
        )
        updated = self._ledger.publish_rule_version(rule, expected_lock_rev=rev)
        self._sync_fence()
        return {"published": True, "snapshot": updated.to_dict(), "fence": self._fence.to_dict()}

    def ingest_and_step(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
        *,
        shard_id: str,
        idempotency_key: str,
        expected_lock_rev: int | None = None,
        cutoff_ts_ms: int | None = None,
        auto_rollback_on_drift: bool = False,
        fallback_rule_version: str | None = None,
    ) -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        self._sync_fence()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        intake = ingest_telemetry_batch(records, cutoff_ts_ms=cutoff_ts_ms)
        attenuated, outlier_units = attenuate_cavitation_outliers(intake.accepted, snap.active_rule.cavitation_limit)

        phase_accs, step_reports, drift_assessments = [], [], []
        phase_reduction_payloads: list[dict[str, Any]] = []
        alert_rows: list[dict[str, Any]] = []
        now_ms = int(time.time() * 1000)
        current_state = snap.model_state
        for phase in ("ebb", "flood"):
            phase_recs = slice_by_tidal_phase(attenuated, phase)
            if not phase_recs:
                continue
            mask_rep = apply_slack_tide_mask(phase_recs, snap.active_rule)
            phase_acc = fold_masked_samples(mask_rep.samples, rule_version=snap.active_rule.rule_version, tidal_phase=phase)
            phase_summary = accumulator_to_summary(phase_acc, variance_floor=snap.active_rule.variance_floor)
            phase_meta = phase_reduction_meta(phase_recs, self._policy)
            assessment = assess_drift_and_fence(phase_recs, phase_summary, current_state, self._fence, self._policy)
            drift_assessments.append(assessment.to_dict())
            if auto_rollback_on_drift and assessment.rollback_recommended and fallback_rule_version:
                rb = self.rollback_version(fallback_rule_version, expected_lock_rev=rev, reason="auto_cavitation_drift_rollback")
                return {"committed": False, "auto_rolled_back": True, "drift_assessment": assessment.to_dict(), "rollback": rb}
            alert = alert_from_assessment(
                assessment, rev=rev + 1, now_ms=now_ms, phase=phase,
                shard_ids=phase_summary.shard_ids,
            )
            if alert is not None:
                alert_rows.append(alert.to_row())
            step_out = step_bidirectional_efficiency(current_state, phase_summary, self._stepper_cfg)
            current_state = step_out.next_state
            phase_accs.append(phase_acc)
            phase_reduction_payloads.append({
                "phase": phase, "accumulator": phase_acc, "summary": phase_summary, "meta": phase_meta,
            })
            step_reports.append({
                "tidal_phase": phase, "prediction_mw": round(step_out.prediction_mw, 6),
                "residual_mw": round(step_out.residual_mw, 6), "effective_lr": round(step_out.effective_lr, 6),
                "skipped_reason": step_out.skipped_reason,
            })

        combined_acc = (
            fold_shards_tree(phase_accs, rule_version=snap.active_rule.rule_version)
            if phase_accs
            else fold_masked_samples(apply_slack_tide_mask(attenuated, snap.active_rule).samples, rule_version=snap.active_rule.rule_version)
        )
        combined_summary = accumulator_to_summary(combined_acc, variance_floor=snap.active_rule.variance_floor)
        commit_out = self._ledger.commit_shard_and_checkpoint(
            shard_id=shard_id, idempotency_key=idempotency_key,
            accumulator=combined_acc, summary=combined_summary, next_state=current_state, expected_lock_rev=rev,
            phase_reductions=phase_reduction_payloads, alerts=alert_rows,
        )
        self._sync_fence()
        return {
            "committed": True, "deduplicated": commit_out.deduplicated, "commit_id": commit_out.commit_id,
            "shard_id": commit_out.shard_id, "lock_rev": commit_out.lock_rev,
            "accepted_count": intake.accepted_count(), "future_quarantined_count": intake.quarantine_count(),
            "malformed_rejected_count": intake.rejected_count(), "attenuated_units": outlier_units,
            "summary": combined_summary.to_dict(), "steps": step_reports,
            "drift_assessments": drift_assessments, "alerts_raised": [row["alert_key"] for row in alert_rows],
            "model_state": commit_out.model_state.to_dict(),
        }

    def retract_shard(self, shard_id: str, *, expected_lock_rev: int | None = None, reason: str = "late_retraction") -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        out = self._ledger.retract_shard(shard_id, expected_lock_rev=rev, reason=reason)
        self._sync_fence()
        # Re-verify the surviving valid records and rebuild weights, generation snapshot and
        # alert conclusions in the same repair sweep so nothing stays at the pre-retraction state.
        repair = self.reconcile(
            trigger_type="retraction", trigger_shard_id=shard_id,
            expected_lock_rev=out.lock_rev, reason=reason,
        )
        return {
            "retracted_shard_id": out.retracted_shard_id, "rule_version": out.rule_version,
            "lock_rev": out.lock_rev, "remaining_shard_count": out.remaining_shard_count,
            "recomputed_summary": out.recomputed_summary.to_dict(),
            "reconciliation": repair,
            "generation_snapshot": repair["after"]["generation_snapshot"],
            "alerts_corrected": repair["alerts"]["corrected"],
            "repair_within_limits": repair["within_limits"],
        }

    def rollback_version(self, target_rule_version: str, *, expected_lock_rev: int | None = None, reason: str = "manual_rollback") -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        rb = self._ledger.rollback_to_version(target_rule_version, expected_lock_rev=rev, reason=reason)
        self._fence = record_rollback_fence(
            self._fence, rb.fenced_versions, rb.restored_rule.rule_version, rb.lock_rev, rb.quarantined_shards,
        )
        rebased = rebase_state_for_version(rb.restored_state, rb.restored_rule.rule_version, rb.lock_rev, reset_weights=False)
        # Rebuild the restored active version from its surviving committed reductions and correct
        # alerts/snapshots so rollback does not leave old conclusions or stale weights behind.
        repair = self.reconcile(
            trigger_type="version_rollback", trigger_ref=target_rule_version,
            scope="station", granularity="station",
            expected_lock_rev=rb.lock_rev, reason=reason,
        )
        return {"rolled_back": True, "rollback": rb.to_dict(), "rebased_state": rebased.to_dict(), "fence": self._fence.to_dict(), "reconciliation": repair}

    # ------------------------------------------------------- reconciliation / repair

    def reconcile(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]] | None = None,
        *,
        trigger_type: str = "manual_reconcile",
        trigger_shard_id: str | None = None,
        trigger_ref: str | None = None,
        trigger_refs: Iterable[str] | None = None,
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
        """Re-verify valid records and rebuild full output, efficiency weights, snapshot and alerts."""
        return self._reconciler.reconcile(
            records,
            trigger_type=trigger_type,
            trigger_shard_id=trigger_shard_id,
            trigger_ref=trigger_ref,
            trigger_refs=tuple(trigger_refs) if trigger_refs is not None else None,
            scope=scope,
            granularity=granularity,
            deadline_ms=deadline_ms,
            max_peak_kib=max_peak_kib,
            segment_gap_ms=segment_gap_ms,
            idempotency_key=idempotency_key,
            expected_lock_rev=expected_lock_rev,
            cutoff_ts_ms=cutoff_ts_ms,
            reason=reason,
            enforce_limits=enforce_limits,
        )

    def backfill_records(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
        *,
        shard_id: str,
        idempotency_key: str,
        source_rule_version: str | None = None,
        expected_lock_rev: int | None = None,
        cutoff_ts_ms: int | None = None,
        reason: str = "old_data_backfill",
    ) -> dict[str, Any]:
        """Backfill late/old data with version routing.

        * No declared version (or the active version) -> normal idempotent active ingest.
        * A known non-fenced historical version -> reduced with that version's rule and committed
          to the old version's own ledger chain; the current active version is never written.
        * A fenced/unknown version -> the write is refused, an alert + audit evidence row is stored,
          and ``StaleVersionRejectedError`` is raised.
        """
        snap = self._ledger.get_active_snapshot()
        self._sync_fence()
        declared = str(source_rule_version).strip() if source_rule_version else None

        if not declared or declared == snap.active_rule.rule_version:
            result = self.ingest_and_step(
                records, shard_id=shard_id, idempotency_key=idempotency_key,
                expected_lock_rev=expected_lock_rev, cutoff_ts_ms=cutoff_ts_ms,
            )
            result["routed_rule_version"] = snap.active_rule.rule_version
            result["cross_version"] = False
            result["backfill_reason"] = reason
            return result

        target_rule = self._ledger.get_rule_version(declared)
        if target_rule is None:
            self._record_blocked_backfill_alert(
                declared, snap.active_rule.rule_version, shard_id, f"unknown_rule_version:{declared}", snap.lock_rev,
            )
            raise StaleVersionRejectedError(f"backfill target rule_version not found: {declared}")
        if not target_rule.is_active:
            self._record_blocked_backfill_alert(
                declared, snap.active_rule.rule_version, shard_id, "fenced_rule_version", snap.lock_rev,
            )
            raise StaleVersionRejectedError(f"backfill target rule_version is fenced: {declared}")

        intake = ingest_telemetry_batch(records, cutoff_ts_ms=cutoff_ts_ms)
        attenuated, outlier_units = attenuate_cavitation_outliers(intake.accepted, target_rule.cavitation_limit)
        current_state = self._ledger.get_clean_model_state(declared)
        phase_accs: list[Any] = []
        phase_payloads: list[dict[str, Any]] = []
        alert_rows: list[dict[str, Any]] = []
        drift_reports: list[dict[str, Any]] = []
        now_ms = int(time.time() * 1000)
        # The routed batch belongs to its own historical version context; evaluate it against a
        # fence bound to that version (the ledger still refuses fenced/unknown targets below).
        target_fence = create_version_fence(
            declared, snap.lock_rev, snap.fenced_versions, snap.quarantined_shards,
        )
        for phase in ("ebb", "flood"):
            phase_recs = slice_by_tidal_phase(attenuated, phase)
            if not phase_recs:
                continue
            mask_rep = apply_slack_tide_mask(phase_recs, target_rule)
            phase_acc = fold_masked_samples(
                mask_rep.samples, rule_version=declared, tidal_phase=phase,
            )
            phase_summary = accumulator_to_summary(phase_acc, variance_floor=target_rule.variance_floor)
            meta = phase_reduction_meta(phase_recs, self._policy)
            assessment = assess_drift_and_fence(phase_recs, phase_summary, current_state, target_fence, self._policy)
            drift_reports.append(assessment.to_dict())
            alert = alert_from_assessment(
                assessment, rev=snap.lock_rev, now_ms=now_ms, phase=phase, shard_ids=phase_summary.shard_ids,
            )
            if alert is not None:
                alert_rows.append(alert.to_row())
            step_out = step_bidirectional_efficiency(current_state, phase_summary, self._stepper_cfg)
            current_state = step_out.next_state
            phase_accs.append(phase_acc)
            phase_payloads.append({"phase": phase, "accumulator": phase_acc, "summary": phase_summary, "meta": meta})

        combined_acc = (
            fold_shards_tree(phase_accs, rule_version=declared)
            if phase_accs
            else fold_masked_samples(
                apply_slack_tide_mask(attenuated, target_rule).samples, rule_version=declared,
            )
        )
        combined_summary = accumulator_to_summary(combined_acc, variance_floor=target_rule.variance_floor)
        commit_out = self._ledger.commit_backfill_shard(
            shard_id=shard_id, idempotency_key=idempotency_key,
            accumulator=combined_acc, summary=combined_summary, next_state=current_state,
            expected_lock_rev=expected_lock_rev if expected_lock_rev is not None else snap.lock_rev,
            phase_reductions=phase_payloads, alerts=alert_rows,
        )
        version_repair = self._reconciler.rebuild_version(
            declared,
            idempotency_key=f"{idempotency_key}:version-rebuild",
            trigger_type="cross_version_backfill", trigger_ref=shard_id,
            reason=reason,
        )
        self._sync_fence()
        return {
            "committed": True, "deduplicated": commit_out.deduplicated, "commit_id": commit_out.commit_id,
            "shard_id": shard_id, "target_rule_version": declared,
            "active_rule_version": snap.active_rule.rule_version, "cross_version": True,
            "lock_rev": commit_out.lock_rev,
            "accepted_count": intake.accepted_count(), "attenuated_units": outlier_units,
            "summary": combined_summary.to_dict(), "drift_assessments": drift_reports,
            "version_rebuild": version_repair,
            "model_state": commit_out.model_state.to_dict(),
        }

    def _record_blocked_backfill_alert(
        self, target_version: str, active_version: str, shard_id: str, reason: str, rev: int,
    ) -> None:
        alert = alert_from_blocked_version(
            target_rule_version=target_version, active_rule_version=active_version,
            shard_id=shard_id, reason=reason, rev=rev, now_ms=int(time.time() * 1000),
        )
        self._ledger.insert_alert(alert.to_row())
        self._ledger.record_audit_event(
            "BACKFILL_BLOCKED", active_version, rev,
            {"target_rule_version": target_version, "shard_id": shard_id, "reason": reason},
        )

    def list_alerts(self, *, status: str | None = None, rule_version: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        return self._ledger.list_alerts(status=status, rule_version=rule_version, limit=limit)

    def judge_repair_scope(
        self,
        records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]] | None = None,
        *,
        trigger_type: str = "manual_reconcile",
        trigger_shard_id: str | None = None,
        trigger_ref: str | None = None,
        scope: str = "auto",
        granularity: str | None = None,
        deadline_ms: float | None = None,
        max_peak_kib: float | None = None,
        segment_gap_ms: int | None = None,
        cutoff_ts_ms: int | None = None,
    ) -> dict[str, Any]:
        """Read-only affected-scope and repair-granularity decision (no ledger mutation)."""
        return self._reconciler.preview_scope(
            records,
            trigger_type=trigger_type,
            trigger_shard_id=trigger_shard_id,
            trigger_ref=trigger_ref,
            scope=scope,
            granularity=granularity,
            deadline_ms=deadline_ms,
            max_peak_kib=max_peak_kib,
            segment_gap_ms=segment_gap_ms,
            cutoff_ts_ms=cutoff_ts_ms,
        )

    def list_reconciliations(self, limit: int = 20) -> list[dict[str, Any]]:
        return self._ledger.list_reconciliation_run_summaries(limit=limit)

    # Semantic aliases for the repair/reconciliation entry points.
    def reconcile_valid_records(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`reconcile` emphasizing the re-verification of valid records."""
        return self.reconcile(*args, **kwargs)

    def run_reconciliation(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`reconcile`."""
        return self.reconcile(*args, **kwargs)

    def repair(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`reconcile` (the repair entry point)."""
        return self.reconcile(*args, **kwargs)

    def determine_repair_scope(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`judge_repair_scope`."""
        return self.judge_repair_scope(*args, **kwargs)

    def run_repair_demo_workflow(self) -> dict[str, Any]:
        return run_repair_demo_workflow(self)

    def run_repair_fuzz(self, *, rounds: int = 12, seed: int = 20261209, items_per_shard: int = 12) -> dict[str, Any]:
        return run_repair_fuzz(self, rounds=rounds, seed=seed, shards_per_round=3,
                               records_per_shard=items_per_shard)

    def run_demo_workflow(self) -> dict[str, Any]:
        stream = build_synthetic_tidal_stream(60, rule_seed=19, include_slack=True, include_future_leak=True)
        cutoff = stream[-2].ts_ms
        intake = ingest_telemetry_batch(stream, cutoff_ts_ms=cutoff)
        rule = self._ledger.get_active_snapshot().active_rule
        return {
            "station_id": self._defaults.get("station_id"),
            "parity": verify_five_way_parity(intake.accepted, rule, micro_batch_size=6).to_dict(),
            "ingest_result": self.ingest_and_step(stream, shard_id="demo-cycle-01", idempotency_key="demo-cycle-01-k1", cutoff_ts_ms=cutoff),
            "rollback_isolation": verify_rollback_isolation(":memory:").to_dict(),
        }

    def run_fault_replay(self) -> dict[str, Any]:
        rollback_probe = verify_rollback_isolation(":memory:")
        parity_probe = verify_five_way_parity(
            build_synthetic_tidal_stream(48, rule_seed=23, include_slack=True),
            TideTableRule(rule_version="tide-v1.0", lock_rev=1), micro_batch_size=4,
        )
        res_a = self.ingest_and_step(build_synthetic_tidal_stream(20, rule_seed=3), shard_id="replay-a", idempotency_key="replay-a-1")
        res_b = self.ingest_and_step(build_synthetic_tidal_stream(20, rule_seed=11), shard_id="replay-b", idempotency_key="replay-b-1")
        retract_res = self.retract_shard("replay-b", expected_lock_rev=res_b["lock_rev"], reason="late_fault_retract")
        return {
            "passed": bool(rollback_probe.passed and parity_probe.passed and retract_res["remaining_shard_count"] == 1),
            "rollback_isolation": rollback_probe.to_dict(), "parity_probe": parity_probe.to_dict(),
            "shard_a_commit": res_a["commit_id"], "retraction": retract_res,
        }

    def run_bench(self, items: int = 400) -> dict[str, Any]:
        return run_linear_bench_probe(items).to_dict()
