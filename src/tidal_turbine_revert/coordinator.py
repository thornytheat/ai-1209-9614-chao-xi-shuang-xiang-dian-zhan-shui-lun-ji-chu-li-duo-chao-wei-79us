from __future__ import annotations

import json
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
        current_state = snap.model_state
        for phase in ("ebb", "flood"):
            phase_recs = slice_by_tidal_phase(attenuated, phase)
            if not phase_recs:
                continue
            mask_rep = apply_slack_tide_mask(phase_recs, snap.active_rule)
            phase_acc = fold_masked_samples(mask_rep.samples, rule_version=snap.active_rule.rule_version, tidal_phase=phase)
            phase_summary = accumulator_to_summary(phase_acc, variance_floor=snap.active_rule.variance_floor)
            assessment = assess_drift_and_fence(phase_recs, phase_summary, current_state, self._fence, self._policy)
            drift_assessments.append(assessment.to_dict())
            if auto_rollback_on_drift and assessment.rollback_recommended and fallback_rule_version:
                rb = self.rollback_version(fallback_rule_version, expected_lock_rev=rev, reason="auto_cavitation_drift_rollback")
                return {"committed": False, "auto_rolled_back": True, "drift_assessment": assessment.to_dict(), "rollback": rb}
            step_out = step_bidirectional_efficiency(current_state, phase_summary, self._stepper_cfg)
            current_state = step_out.next_state
            phase_accs.append(phase_acc)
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
        )
        self._sync_fence()
        return {
            "committed": True, "deduplicated": commit_out.deduplicated, "commit_id": commit_out.commit_id,
            "shard_id": commit_out.shard_id, "lock_rev": commit_out.lock_rev,
            "accepted_count": intake.accepted_count(), "future_quarantined_count": intake.quarantine_count(),
            "malformed_rejected_count": intake.rejected_count(), "attenuated_units": outlier_units,
            "summary": combined_summary.to_dict(), "steps": step_reports,
            "drift_assessments": drift_assessments, "model_state": commit_out.model_state.to_dict(),
        }

    def retract_shard(self, shard_id: str, *, expected_lock_rev: int | None = None, reason: str = "late_retraction") -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        out = self._ledger.retract_shard(shard_id, expected_lock_rev=rev, reason=reason)
        self._sync_fence()
        return {
            "retracted_shard_id": out.retracted_shard_id, "rule_version": out.rule_version,
            "lock_rev": out.lock_rev, "remaining_shard_count": out.remaining_shard_count,
            "recomputed_summary": out.recomputed_summary.to_dict(),
        }

    def rollback_version(self, target_rule_version: str, *, expected_lock_rev: int | None = None, reason: str = "manual_rollback") -> dict[str, Any]:
        snap = self._ledger.get_active_snapshot()
        rev = snap.lock_rev if expected_lock_rev is None else expected_lock_rev
        rb = self._ledger.rollback_to_version(target_rule_version, expected_lock_rev=rev, reason=reason)
        self._fence = record_rollback_fence(
            self._fence, rb.fenced_versions, rb.restored_rule.rule_version, rb.lock_rev, rb.quarantined_shards,
        )
        rebased = rebase_state_for_version(rb.restored_state, rb.restored_rule.rule_version, rb.lock_rev, reset_weights=False)
        return {"rolled_back": True, "rollback": rb.to_dict(), "rebased_state": rebased.to_dict(), "fence": self._fence.to_dict()}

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
