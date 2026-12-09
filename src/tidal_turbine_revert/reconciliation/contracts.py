"""Reconciliation and repair contracts for post-retraction / backfill re-verification.

The repair subsystem answers four questions that the streaming ingest path cannot:

1. Which *valid* records still contribute after a shard withdrawal / backfill / version move?
2. What is the affected tide-segment closure (so a too-narrow repair does not leave
   upstream/downstream shards of the same tidal segment inconsistent)?
3. Which repair granularity fits the dispatch time / memory budget, and why?
4. What evidence (digests, scope, plan, metrics, alert corrections) was left behind?
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

SCOPE_SHARD = "shard"
SCOPE_SEGMENT = "segment"
SCOPE_PHASE = "phase"
SCOPE_STATION = "station"
GRANULARITY_LEVELS: tuple[str, ...] = (SCOPE_SHARD, SCOPE_SEGMENT, SCOPE_PHASE, SCOPE_STATION)

TRIGGER_RETRACTION = "retraction"
TRIGGER_BACKFILL = "backfill"
TRIGGER_CROSS_VERSION_BACKFILL = "cross_version_backfill"
TRIGGER_VERSION_SWITCH = "version_switch"
TRIGGER_ROLLBACK = "version_rollback"
TRIGGER_MANUAL = "manual_reconcile"

ALERT_OPEN = "OPEN"
ALERT_CORRECTED = "CORRECTED"
ALERT_RESOLVED = "RESOLVED"
ALERT_SUPPRESSED = "SUPPRESSED"

SEVERITY_WARNING = "warning"
SEVERITY_CRITICAL = "critical"

PHASE_RANK: dict[str, int] = {"ebb": 0, "flood": 1, "slack": 2, "all": 3}

# Alert type priority when a single phase assessment carries several conclusions.
ALERT_TYPE_PRIORITY: dict[str, int] = {
    "stale_version": 0,
    "cavitation_drift": 1,
    "head_variance_drift": 2,
    "residual_drift": 3,
    "scope_deviation": 4,
    "backfill_version_mismatch": 0,
}


class ReconciliationError(ValueError):
    """Raised when a reconciliation request is structurally or data-integrity invalid."""


class RepairLimitExceeded(RuntimeError):
    """Raised in enforce-limit mode when the measured repair breached a production budget."""


@dataclass(frozen=True, slots=True)
class RepairLimits:
    """Production guardrails for a single repair run (time and traced memory peaks)."""

    deadline_ms: float = 5000.0
    max_peak_kib: float = 262144.0  # 256 MiB
    segment_gap_ms: int = 120_000
    cost_per_record_ms: float = 0.02
    cost_per_shard_ms: float = 1.5
    peak_base_kib: float = 2048.0
    peak_per_record_kib: float = 0.6

    @classmethod
    def from_defaults(cls, defaults: MappingLike | None = None) -> "RepairLimits":
        data = defaults or {}
        return cls(
            deadline_ms=float(data.get("repair_deadline_ms", cls.deadline_ms)),
            max_peak_kib=float(data.get("repair_max_peak_kib", cls.max_peak_kib)),
            segment_gap_ms=int(data.get("tide_segment_gap_ms", cls.segment_gap_ms)),
            cost_per_record_ms=float(data.get("repair_cost_per_record_ms", cls.cost_per_record_ms)),
            cost_per_shard_ms=float(data.get("repair_cost_per_shard_ms", cls.cost_per_shard_ms)),
            peak_base_kib=float(data.get("repair_peak_base_kib", cls.peak_base_kib)),
            peak_per_record_kib=float(data.get("repair_peak_per_record_kib", cls.peak_per_record_kib)),
        )

    def overrides(
        self,
        *,
        deadline_ms: float | None = None,
        max_peak_kib: float | None = None,
        segment_gap_ms: int | None = None,
    ) -> "RepairLimits":
        return RepairLimits(
            deadline_ms=self.deadline_ms if deadline_ms is None else float(deadline_ms),
            max_peak_kib=self.max_peak_kib if max_peak_kib is None else float(max_peak_kib),
            segment_gap_ms=self.segment_gap_ms if segment_gap_ms is None else int(segment_gap_ms),
            cost_per_record_ms=self.cost_per_record_ms,
            cost_per_shard_ms=self.cost_per_shard_ms,
            peak_base_kib=self.peak_base_kib,
            peak_per_record_kib=self.peak_per_record_kib,
        )

    def estimate(self, record_count: int, shard_count: int) -> tuple[float, float]:
        """Conservative O(N) cost estimate used by the granularity planner."""
        records = max(0, int(record_count))
        shards = max(0, int(shard_count))
        est_ms = self.cost_per_shard_ms * shards + self.cost_per_record_ms * records
        est_peak_kib = self.peak_base_kib + self.peak_per_record_kib * records
        return est_ms, est_peak_kib

    def to_dict(self) -> dict[str, Any]:
        return {
            "deadline_ms": self.deadline_ms,
            "max_peak_kib": self.max_peak_kib,
            "segment_gap_ms": self.segment_gap_ms,
            "cost_per_record_ms": self.cost_per_record_ms,
            "cost_per_shard_ms": self.cost_per_shard_ms,
            "peak_base_kib": self.peak_base_kib,
            "peak_per_record_kib": self.peak_per_record_kib,
        }


# Minimal structural type alias so contracts stay import-light.
MappingLike = dict[str, Any]


@dataclass(frozen=True, slots=True)
class ShardNode:
    """A logical shard observed from telemetry records and/or the WAL commit ledger."""

    shard_id: str
    phases: tuple[str, ...] = ()
    ts_min: int | None = None
    ts_max: int | None = None
    unit_ids: tuple[str, ...] = ()
    record_count: int = 0
    commit_ids: tuple[int, ...] = ()
    inner_shard_ids: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "phases": list(self.phases),
            "ts_min": self.ts_min,
            "ts_max": self.ts_max,
            "unit_ids": list(self.unit_ids),
            "record_count": self.record_count,
            "commit_ids": list(self.commit_ids),
            "inner_shard_ids": list(self.inner_shard_ids),
            "sources": list(self.sources),
        }


@dataclass(frozen=True, slots=True)
class ScopeEdge:
    left: str
    right: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {"left": self.left, "right": self.right, "reason": self.reason}


@dataclass(frozen=True, slots=True)
class AffectedScope:
    """The system-judged affected range and the evidence for why it closes where it does."""

    trigger_type: str
    trigger_refs: tuple[str, ...]
    seed_shard_ids: tuple[str, ...]
    segment_keys: tuple[str, ...]
    shard_ids: tuple[str, ...]
    nodes: tuple[ShardNode, ...]
    edges: tuple[ScopeEdge, ...]
    phase_set: tuple[str, ...]
    unit_ids: tuple[str, ...]
    ts_min: int | None
    ts_max: int | None
    closure_reasons: tuple[str, ...]
    segment_coupled: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "trigger_type": self.trigger_type,
            "trigger_refs": list(self.trigger_refs),
            "seed_shard_ids": list(self.seed_shard_ids),
            "segment_keys": list(self.segment_keys),
            "shard_ids": list(self.shard_ids),
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
            "phase_set": list(self.phase_set),
            "unit_ids": list(self.unit_ids),
            "ts_min": self.ts_min,
            "ts_max": self.ts_max,
            "closure_reasons": list(self.closure_reasons),
            "segment_coupled": self.segment_coupled,
        }


@dataclass(frozen=True, slots=True)
class GranularityCandidate:
    granularity: str
    shard_count: int
    record_count: int
    estimated_ms: float
    estimated_peak_kib: float
    fits_deadline: bool
    fits_memory: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "granularity": self.granularity,
            "shard_count": self.shard_count,
            "record_count": self.record_count,
            "estimated_ms": round(self.estimated_ms, 3),
            "estimated_peak_kib": round(self.estimated_peak_kib, 2),
            "fits_deadline": self.fits_deadline,
            "fits_memory": self.fits_memory,
        }


@dataclass(frozen=True, slots=True)
class RepairPlan:
    """Granularity decision under the dispatch time/memory budget."""

    selected_granularity: str
    requested_granularity: str
    mandatory_floor: str
    selection_reason: str
    candidates: tuple[GranularityCandidate, ...]
    deadline_ms: float
    max_peak_kib: float
    scope_shard_count: int
    scope_record_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "selected_granularity": self.selected_granularity,
            "requested_granularity": self.requested_granularity,
            "mandatory_floor": self.mandatory_floor,
            "selection_reason": self.selection_reason,
            "candidates": [c.to_dict() for c in self.candidates],
            "deadline_ms": self.deadline_ms,
            "max_peak_kib": self.max_peak_kib,
            "scope_shard_count": self.scope_shard_count,
            "scope_record_count": self.scope_record_count,
        }


@dataclass(frozen=True, slots=True)
class AlertRecord:
    alert_key: str
    alert_type: str
    severity: str
    rule_version: str
    status: str = ALERT_OPEN
    phase: str | None = None
    shard_ids: tuple[str, ...] = ()
    unit_ids: tuple[str, ...] = ()
    title: str = ""
    conclusion: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)
    first_seen_rev: int = 0
    last_seen_rev: int = 0
    resolved_rev: int | None = None
    reconciliation_id: str | None = None
    created_at_ms: int = 0
    updated_at_ms: int = 0

    def to_row(self) -> dict[str, Any]:
        return {
            "alert_key": self.alert_key,
            "alert_type": self.alert_type,
            "severity": self.severity,
            "rule_version": self.rule_version,
            "status": self.status,
            "phase": self.phase,
            "shard_ids": list(self.shard_ids),
            "unit_ids": list(self.unit_ids),
            "title": self.title,
            "conclusion": self.conclusion,
            "metrics": dict(self.metrics),
            "first_seen_rev": self.first_seen_rev,
            "last_seen_rev": self.last_seen_rev,
            "resolved_rev": self.resolved_rev,
            "reconciliation_id": self.reconciliation_id,
            "created_at_ms": self.created_at_ms,
            "updated_at_ms": self.updated_at_ms,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "AlertRecord":
        return cls(
            alert_key=str(row["alert_key"]),
            alert_type=str(row["alert_type"]),
            severity=str(row.get("severity", SEVERITY_WARNING)),
            rule_version=str(row["rule_version"]),
            status=str(row.get("status", ALERT_OPEN)),
            phase=row.get("phase"),
            shard_ids=tuple(row.get("shard_ids", ()) or ()),
            unit_ids=tuple(row.get("unit_ids", ()) or ()),
            title=str(row.get("title", "")),
            conclusion=str(row.get("conclusion", "")),
            metrics=dict(row.get("metrics", {}) or {}),
            first_seen_rev=int(row.get("first_seen_rev", 0)),
            last_seen_rev=int(row.get("last_seen_rev", 0)),
            resolved_rev=row.get("resolved_rev"),
            reconciliation_id=row.get("reconciliation_id"),
            created_at_ms=int(row.get("created_at_ms", 0)),
            updated_at_ms=int(row.get("updated_at_ms", 0)),
        )


@dataclass(frozen=True, slots=True)
class AlertCorrection:
    alert_key: str
    reason: str
    previous_type: str
    rule_version: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_key": self.alert_key,
            "reason": self.reason,
            "previous_type": self.previous_type,
            "rule_version": self.rule_version,
        }


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    run_id: str
    idempotency_key: str | None
    deduplicated: bool
    status: str
    trigger: dict[str, Any]
    scope: AffectedScope
    plan: RepairPlan
    limits: dict[str, Any]
    counts: dict[str, int]
    elapsed_ms: float
    peak_kib: float
    within_time_limit: bool
    within_memory_limit: bool
    within_limits: bool
    before: dict[str, Any]
    after: dict[str, Any]
    summary: dict[str, Any]
    phase_summaries: list[dict[str, Any]]
    output_totals: dict[str, float]
    alerts: dict[str, Any]
    evidence: tuple[dict[str, Any], ...]
    evidence_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "idempotency_key": self.idempotency_key,
            "deduplicated": self.deduplicated,
            "status": self.status,
            "trigger": dict(self.trigger),
            "scope": self.scope.to_dict(),
            "plan": self.plan.to_dict(),
            "limits": dict(self.limits),
            "counts": dict(self.counts),
            "elapsed_ms": round(self.elapsed_ms, 3),
            "peak_kib": round(self.peak_kib, 2),
            "within_time_limit": self.within_time_limit,
            "within_memory_limit": self.within_memory_limit,
            "within_limits": self.within_limits,
            "before": dict(self.before),
            "after": dict(self.after),
            "summary": dict(self.summary),
            "phase_summaries": list(self.phase_summaries),
            "output_totals": dict(self.output_totals),
            "alerts": dict(self.alerts),
            "evidence": [dict(item) for item in self.evidence],
            "evidence_digest": self.evidence_digest,
        }


def canonical_json_digest(payload: Any) -> str:
    """Deterministic SHA-256 digest over sort-keyed JSON for repair evidence."""
    import hashlib

    raw = json_dumps(payload)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def json_dumps(payload: Any) -> str:
    import json

    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
