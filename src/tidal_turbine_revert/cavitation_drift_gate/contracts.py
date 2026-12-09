from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class CavitationPolicy:
    cavitation_limit: float = 0.72
    residual_drift_limit: float = 18.0
    head_variance_limit: float = 25.0
    max_outlier_ratio: float = 0.35


@dataclass(frozen=True, slots=True)
class VersionFenceState:
    active_rule_version: str
    active_lock_rev: int
    fenced_versions: frozenset[str] = frozenset()
    quarantined_shards: frozenset[str] = frozenset()

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_rule_version": self.active_rule_version,
            "active_lock_rev": self.active_lock_rev,
            "fenced_versions": sorted(self.fenced_versions),
            "quarantined_shards": sorted(self.quarantined_shards),
        }


@dataclass(frozen=True, slots=True)
class CavitationDriftAssessment:
    passed: bool
    rule_version: str
    max_cavitation_index: float
    outlier_unit_ids: tuple[str, ...]
    stale_version_rejected: bool
    drift_score: float
    reasons: tuple[str, ...]
    rollback_recommended: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "rule_version": self.rule_version,
            "max_cavitation_index": self.max_cavitation_index,
            "outlier_unit_ids": list(self.outlier_unit_ids),
            "stale_version_rejected": self.stale_version_rejected,
            "drift_score": self.drift_score,
            "reasons": list(self.reasons),
            "rollback_recommended": self.rollback_recommended,
        }
