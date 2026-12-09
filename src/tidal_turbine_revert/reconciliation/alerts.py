"""Alert ledger reconciliation.

Alerts are derived from drift/cavitation/stale-version assessments and keyed by a
deterministic identity so that:

* the same conclusion re-raised by a rerun upserts the same row (no duplicate alerts);
* a repair that removes the underlying valid records corrects the stale conclusion
  (``OPEN -> CORRECTED``) in the same atomic ledger transaction as the rebuilt snapshot;
* alerts belonging to fenced / rolled-back rule versions are corrected with the rollback.
"""

from __future__ import annotations

import hashlib
from typing import Any, Mapping, Sequence

from tidal_turbine_revert.cavitation_drift_gate.contracts import CavitationDriftAssessment

from .contracts import (
    ALERT_CORRECTED,
    ALERT_OPEN,
    ALERT_TYPE_PRIORITY,
    SEVERITY_CRITICAL,
    SEVERITY_WARNING,
    AlertCorrection,
    AlertRecord,
)


def alert_key(
    alert_type: str,
    rule_version: str,
    phase: str | None,
    shard_ids: Sequence[str],
    unit_ids: Sequence[str] = (),
) -> str:
    """Stable content key for an alert conclusion (rerun-safe identity)."""
    raw = "|".join([
        str(alert_type), str(rule_version), str(phase or "all"),
        ",".join(sorted(set(str(s) for s in shard_ids))),
        ",".join(sorted(set(str(u) for u in unit_ids))),
    ])
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"alt-{alert_type}-{digest}"


def classify_alert_type(reasons: Sequence[str]) -> tuple[str, str]:
    """Pick the dominant alert type and a human-readable title from assessment reasons."""
    reason_list = tuple(reasons or ())
    for prefix, alert_type, title, severity in (
        ("stale_version", "stale_version", "Stale or fenced calibration version blocked", SEVERITY_CRITICAL),
        ("summary_version_fenced", "stale_version", "Summary bound to a fenced rule version", SEVERITY_CRITICAL),
        ("fenced_model_version", "stale_version", "Efficiency state bound to a fenced rule version", SEVERITY_CRITICAL),
        ("future_lock_rev", "stale_version", "Checkpoint revision ahead of active ledger", SEVERITY_CRITICAL),
        ("quarantined_shard", "stale_version", "Quarantined shard referenced by reduction", SEVERITY_CRITICAL),
        ("quarantined_shards", "stale_version", "Quarantined shard referenced by reduction", SEVERITY_CRITICAL),
        ("cavitation_exceeded", "cavitation_drift", "Cavitation index exceedance on active units", SEVERITY_CRITICAL),
        ("head_variance_drift", "head_variance_drift", "Tide head variance drift beyond policy", SEVERITY_WARNING),
        ("residual_drift_exceeded", "residual_drift", "Efficiency residual drift beyond policy", SEVERITY_WARNING),
    ):
        for reason in reason_list:
            if reason.startswith(prefix):
                return alert_type, title
    if reason_list:
        return "drift_assessment", "Tidal drift assessment flagged"
    return "drift_assessment", "Tidal drift assessment flagged"


def alert_from_assessment(
    assessment: CavitationDriftAssessment,
    *,
    rev: int,
    now_ms: int,
    phase: str | None = None,
    reconciliation_id: str | None = None,
    shard_ids: Sequence[str] | None = None,
) -> AlertRecord | None:
    """Translate a phase drift assessment into a persistent alert, or ``None`` when clean."""
    if assessment.passed and not assessment.rollback_recommended and not assessment.reasons:
        return None
    alert_type, title = classify_alert_type(assessment.reasons)
    shards = tuple(sorted(set(shard_ids or ())))
    units = tuple(assessment.outlier_unit_ids or ())
    key = alert_key(alert_type, assessment.rule_version, phase, shards, units)
    severity = SEVERITY_CRITICAL if alert_type in {"stale_version", "cavitation_drift"} else SEVERITY_WARNING
    conclusion = "; ".join(assessment.reasons) if assessment.reasons else "drift gate flagged the phase"
    metrics = {
        "passed": assessment.passed,
        "max_cavitation_index": assessment.max_cavitation_index,
        "drift_score": round(assessment.drift_score, 6),
        "rollback_recommended": assessment.rollback_recommended,
        "reasons": list(assessment.reasons),
        "outlier_unit_ids": list(assessment.outlier_unit_ids),
    }
    return AlertRecord(
        alert_key=key,
        alert_type=alert_type,
        severity=severity,
        rule_version=assessment.rule_version,
        status=ALERT_OPEN,
        phase=phase,
        shard_ids=shards,
        unit_ids=units,
        title=title,
        conclusion=conclusion,
        metrics=metrics,
        first_seen_rev=rev,
        last_seen_rev=rev,
        reconciliation_id=reconciliation_id,
        created_at_ms=now_ms,
        updated_at_ms=now_ms,
    )


def alert_from_blocked_version(
    *,
    target_rule_version: str,
    active_rule_version: str,
    shard_id: str,
    reason: str,
    rev: int,
    now_ms: int,
) -> AlertRecord:
    """Build the evidence alert for an old-version write that was refused into the current version."""
    alert_type = "backfill_version_mismatch"
    key = alert_key(alert_type, active_rule_version, None, (shard_id,), ())
    return AlertRecord(
        alert_key=key,
        alert_type=alert_type,
        severity=SEVERITY_CRITICAL,
        rule_version=active_rule_version,
        status=ALERT_OPEN,
        phase=None,
        shard_ids=(shard_id,),
        title="Cross-version backfill refused into active calibration",
        conclusion=f"target={target_rule_version}; active={active_rule_version}; reason={reason}",
        metrics={
            "target_rule_version": target_rule_version,
            "active_rule_version": active_rule_version,
            "reason": reason,
            "write_blocked": True,
        },
        first_seen_rev=rev,
        last_seen_rev=rev,
        created_at_ms=now_ms,
        updated_at_ms=now_ms,
    )


def reconcile_alert_ledger(
    existing: Sequence[AlertRecord | Mapping[str, Any]],
    desired: Sequence[AlertRecord],
    *,
    scope_shard_ids: Sequence[str],
    active_rule_version: str,
    fenced_versions: Sequence[str] = (),
    full_corpus: bool = False,
    run_id: str,
    rev: int,
    now_ms: int,
) -> tuple[list[AlertRecord], list[AlertCorrection], list[AlertRecord]]:
    """Compute alert upserts and corrections for one repair run.

    Returns ``(upserts, corrections, current_open_after)`` where ``current_open_after`` is the
    projected open set (desired reconfirmed + untouched out-of-scope opens).
    """
    existing_records = [
        item if isinstance(item, AlertRecord) else AlertRecord.from_row(item)
        for item in existing
    ]
    desired_by_key = {a.alert_key: a for a in desired}
    scope_set = set(scope_shard_ids)
    fenced_set = set(fenced_versions)

    upserts: list[AlertRecord] = []
    corrections: list[AlertCorrection] = []
    corrected_keys: set[str] = set()

    for alert in desired:
        # Refresh the conclusion/metrics against the rebuilt state while keeping first-seen identity.
        prior = next((old for old in existing_records if old.alert_key == alert.alert_key), None)
        upserts.append(AlertRecord(
            alert_key=alert.alert_key,
            alert_type=alert.alert_type,
            severity=alert.severity,
            rule_version=alert.rule_version,
            status=ALERT_OPEN,
            phase=alert.phase,
            shard_ids=alert.shard_ids,
            unit_ids=alert.unit_ids,
            title=alert.title,
            conclusion=alert.conclusion,
            metrics=alert.metrics,
            first_seen_rev=prior.first_seen_rev if prior is not None else alert.first_seen_rev,
            last_seen_rev=rev,
            resolved_rev=None,
            reconciliation_id=run_id,
            created_at_ms=(prior.created_at_ms if prior is not None and prior.created_at_ms else alert.created_at_ms) or now_ms,
            updated_at_ms=now_ms,
        ))

    for old in existing_records:
        if old.status != ALERT_OPEN:
            continue
        if old.alert_key in desired_by_key:
            continue  # reconfirmed via the desired upsert
        in_scope = bool(set(old.shard_ids) & scope_set) or (not old.shard_ids and full_corpus)
        version_fenced = old.rule_version in fenced_set or (
            old.rule_version != active_rule_version and full_corpus
        )
        if version_fenced:
            corrections.append(AlertCorrection(
                alert_key=old.alert_key,
                reason=f"rule_version {old.rule_version} is fenced/rolled back; conclusion superseded",
                previous_type=old.alert_type,
                rule_version=old.rule_version,
            ))
            corrected_keys.add(old.alert_key)
        elif in_scope or full_corpus:
            corrections.append(AlertCorrection(
                alert_key=old.alert_key,
                reason="re-verified against the valid record set after repair; old conclusion no longer holds",
                previous_type=old.alert_type,
                rule_version=old.rule_version,
            ))
            corrected_keys.add(old.alert_key)

    # Projected open set after the transaction: desired opens + untouched existing opens.
    desired_keys = set(desired_by_key)
    projected_open: list[AlertRecord] = list(desired_by_key.values())
    for old in existing_records:
        if old.status != ALERT_OPEN or old.alert_key in desired_keys or old.alert_key in corrected_keys:
            continue
        projected_open.append(old)

    return upserts, corrections, tuple(sorted(projected_open, key=lambda a: a.alert_key))
