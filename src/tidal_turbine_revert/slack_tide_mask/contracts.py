from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class TideTableRule:
    rule_version: str
    lock_rev: int
    ebb_head_scale: float = 1.0
    flood_head_scale: float = 0.94
    min_active_head_m: float = 1.15
    min_gate_opening_pct: float = 8.0
    cavitation_limit: float = 0.72
    variance_floor: float = 1e-9
    is_active: bool = True

    def phase_scale(self, tidal_phase: str) -> float:
        if tidal_phase == "ebb":
            return self.ebb_head_scale
        if tidal_phase == "flood":
            return self.flood_head_scale
        return 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "lock_rev": self.lock_rev,
            "ebb_head_scale": self.ebb_head_scale,
            "flood_head_scale": self.flood_head_scale,
            "min_active_head_m": self.min_active_head_m,
            "min_gate_opening_pct": self.min_gate_opening_pct,
            "cavitation_limit": self.cavitation_limit,
            "variance_floor": self.variance_floor,
            "is_active": self.is_active,
        }


@dataclass(frozen=True, slots=True)
class MaskedTurbineSample:
    source_key: tuple[str, int, int, str]
    unit_id: str
    ts_ms: int
    record_seq: int
    shard_id: str
    tidal_phase: str
    rule_version: str
    is_active: bool
    mask_reason: str
    effective_weight: float
    scaled_net_head: float
    power_mw: float
    head_elevation_sample: float
    features: tuple[float, float, float, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_id": self.unit_id,
            "ts_ms": self.ts_ms,
            "record_seq": self.record_seq,
            "shard_id": self.shard_id,
            "tidal_phase": self.tidal_phase,
            "rule_version": self.rule_version,
            "is_active": self.is_active,
            "mask_reason": self.mask_reason,
            "effective_weight": self.effective_weight,
            "scaled_net_head": self.scaled_net_head,
            "power_mw": self.power_mw,
            "head_elevation_sample": self.head_elevation_sample,
            "features": list(self.features),
        }


@dataclass(frozen=True, slots=True)
class MaskEvaluationReport:
    rule_version: str
    samples: tuple[MaskedTurbineSample, ...]
    active_count: int
    masked_count: int
    reason_breakdown: dict[str, int] = field(default_factory=dict)
    feature_means: tuple[float, float, float, float] = (0.0, 0.0, 0.0, 0.0)
    feature_variances: tuple[float, float, float, float] = (0.0, 0.0, 0.0, 0.0)
