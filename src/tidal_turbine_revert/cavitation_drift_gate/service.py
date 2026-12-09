from __future__ import annotations

import math
from typing import Any, Iterable, Mapping, Sequence

from tidal_turbine_revert.ebb_flood_stepper.contracts import BidirectionalModelState
from tidal_turbine_revert.runner_power_sum.contracts import RunnerAccumulator, RunnerPowerSummary
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord

from .contracts import (
    CavitationDriftAssessment,
    CavitationPolicy,
    VersionFenceState,
)


def create_version_fence(
    active_rule_version: str,
    active_lock_rev: int = 1,
    fenced_versions: Iterable[str] = (),
    quarantined_shards: Iterable[str] = (),
) -> VersionFenceState:
    """Initialize a stale-version and shard quarantine fence."""
    cleaned_fenced = frozenset(v for v in fenced_versions if v != active_rule_version)
    return VersionFenceState(
        active_rule_version=active_rule_version,
        active_lock_rev=active_lock_rev,
        fenced_versions=cleaned_fenced,
        quarantined_shards=frozenset(quarantined_shards),
    )


def record_rollback_fence(
    fence: VersionFenceState,
    rolled_back_versions: Iterable[str],
    restored_version: str,
    new_lock_rev: int,
    quarantined_shards: Iterable[str] = (),
) -> VersionFenceState:
    """Block superseded calibration versions and dirty shards after a tide-table rollback."""
    updated_fenced = set(fence.fenced_versions) | set(rolled_back_versions)
    updated_fenced.discard(restored_version)
    updated_shards = set(fence.quarantined_shards) | set(quarantined_shards)
    return VersionFenceState(
        active_rule_version=restored_version,
        active_lock_rev=new_lock_rev,
        fenced_versions=frozenset(updated_fenced),
        quarantined_shards=frozenset(updated_shards),
    )


def is_accumulator_fenced(
    acc: RunnerAccumulator,
    fence: VersionFenceState,
) -> tuple[bool, str | None]:
    """Verify whether an accumulator belongs to a fenced version or quarantined shard."""
    if acc.rule_version in fence.fenced_versions:
        return True, f"fenced_rule_version:{acc.rule_version}"
    if acc.rule_version != fence.active_rule_version:
        return True, f"stale_rule_version:{acc.rule_version}!={fence.active_rule_version}"
    dirty_shards = sorted(set(acc.shard_ids) & fence.quarantined_shards)
    if dirty_shards:
        return True, f"quarantined_shards:{','.join(dirty_shards)}"
    return False, None


def is_model_state_fenced(
    state: BidirectionalModelState,
    fence: VersionFenceState,
) -> tuple[bool, str | None]:
    """Verify whether a bidirectional regression state is stale or fenced."""
    if state.rule_version in fence.fenced_versions:
        return True, f"fenced_model_version:{state.rule_version}"
    if state.rule_version != fence.active_rule_version:
        return True, f"stale_model_version:{state.rule_version}!={fence.active_rule_version}"
    if state.lock_rev > fence.active_lock_rev:
        return True, f"future_lock_rev:{state.lock_rev}>{fence.active_lock_rev}"
    return False, None


def attenuate_cavitation_outliers(
    records: Sequence[TurbineTelemetryRecord],
    cavitation_limit: float,
) -> tuple[list[TurbineTelemetryRecord], list[str]]:
    """Attenuate weights on telemetry rows exceeding the cavitation index limit."""
    adjusted: list[TurbineTelemetryRecord] = []
    outlier_units: set[str] = set()
    limit = max(cavitation_limit, 1e-6)
    for rec in records:
        if rec.cavitation_index > limit and rec.status == "active" and rec.unit_weight > 0.0:
            outlier_units.add(rec.unit_id)
            excess_ratio = limit / rec.cavitation_index
            new_weight = round(rec.unit_weight * (excess_ratio ** 2), 8)
            adjusted.append(
                TurbineTelemetryRecord(
                    unit_id=rec.unit_id,
                    ts_ms=rec.ts_ms,
                    record_seq=rec.record_seq,
                    shard_id=rec.shard_id,
                    tidal_phase=rec.tidal_phase,
                    head_upstream_m=rec.head_upstream_m,
                    head_downstream_m=rec.head_downstream_m,
                    blade_pitch_deg=rec.blade_pitch_deg,
                    gate_opening_pct=rec.gate_opening_pct,
                    runner_rpm=rec.runner_rpm,
                    power_mw=rec.power_mw,
                    cavitation_index=rec.cavitation_index,
                    unit_weight=new_weight,
                    status=rec.status,
                )
            )
        else:
            adjusted.append(rec)
    return adjusted, sorted(outlier_units)


def assess_drift_and_fence(
    records: Sequence[TurbineTelemetryRecord],
    summary: RunnerPowerSummary,
    model_state: BidirectionalModelState,
    fence: VersionFenceState,
    policy: CavitationPolicy,
    metrics: Mapping[str, Any] | None = None,
) -> CavitationDriftAssessment:
    """Evaluate cavitation surges, head-variance drift, and stale calibration version fencing.

    When raw records are unavailable (ledger-only repair replay), ``metrics`` may carry the
    per-phase counters captured at ingest: ``cavitation_rows``, ``max_cavitation_index`` and
    ``outlier_units`` so alert conclusions can be re-derived without the original telemetry.
    """
    reasons: list[str] = []
    stale_rejected = False

    if summary.rule_version in fence.fenced_versions or summary.rule_version != fence.active_rule_version:
        stale_rejected = True
        reasons.append(f"summary_version_fenced:{summary.rule_version}")

    model_fenced, model_reason = is_model_state_fenced(model_state, fence)
    if model_fenced and model_reason:
        stale_rejected = True
        reasons.append(model_reason)

    dirty_shards = sorted(set(summary.shard_ids) & fence.quarantined_shards)
    if dirty_shards:
        stale_rejected = True
        reasons.append(f"quarantined_shard:{','.join(dirty_shards)}")

    max_cav = 0.0
    outlier_units: set[str] = set()
    active_rows = 0
    outlier_rows = 0
    if records:
        for rec in records:
            if rec.status == "active" and rec.tidal_phase != "slack" and rec.unit_weight > 0.0:
                active_rows += 1
                if rec.cavitation_index > max_cav:
                    max_cav = rec.cavitation_index
                if rec.cavitation_index > policy.cavitation_limit:
                    outlier_rows += 1
                    outlier_units.add(rec.unit_id)
    elif metrics:
        active_rows = int(metrics.get("active_rows", metrics.get("record_count", 0)) or 0)
        outlier_rows = int(metrics.get("cavitation_rows", 0) or 0)
        max_cav = float(metrics.get("max_cavitation_index", 0.0) or 0.0)
        outlier_units = set(metrics.get("outlier_units", ()) or ())

    if outlier_rows > 0:
        reasons.append(f"cavitation_exceeded:{outlier_rows}_rows")

    if summary.head_variance > policy.head_variance_limit:
        reasons.append(f"head_variance_drift:{summary.head_variance:.4f}")

    drift_score = 0.0
    if summary.active_count > 0:
        branch = model_state.ebb if summary.tidal_phase == "ebb" else model_state.flood
        pred = sum(w * f for w, f in zip(branch.weights, summary.weighted_feature_means)) + branch.bias
        drift_score = abs(pred - summary.power_mean)
        if not math.isfinite(drift_score) or drift_score > policy.residual_drift_limit:
            reasons.append(f"residual_drift_exceeded:{drift_score:.4f}")

    outlier_ratio = (outlier_rows / active_rows) if active_rows > 0 else 0.0
    rollback_recommended = (
        outlier_ratio > policy.max_outlier_ratio
        or drift_score > policy.residual_drift_limit
        or stale_rejected
    )
    passed = (not stale_rejected) and (not rollback_recommended) and (summary.head_variance <= policy.head_variance_limit)

    return CavitationDriftAssessment(
        passed=passed,
        rule_version=summary.rule_version,
        max_cavitation_index=max_cav,
        outlier_unit_ids=tuple(sorted(outlier_units)),
        stale_version_rejected=stale_rejected,
        drift_score=drift_score,
        reasons=tuple(reasons),
        rollback_recommended=rollback_recommended,
    )
