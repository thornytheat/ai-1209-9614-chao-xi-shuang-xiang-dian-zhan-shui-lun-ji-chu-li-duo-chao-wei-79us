from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Any

VALID_TIDAL_PHASES = frozenset({"ebb", "flood", "slack"})
VALID_STATUS_FLAGS = frozenset({"active", "slack", "offline", "padding", "maintenance"})


class FeedValidationError(ValueError):
    """Raised when sluice telemetry input violates structural or physical constraints."""


@dataclass(frozen=True, slots=True)
class TurbineTelemetryRecord:
    unit_id: str
    ts_ms: int
    record_seq: int
    shard_id: str
    tidal_phase: str
    head_upstream_m: float
    head_downstream_m: float
    blade_pitch_deg: float
    gate_opening_pct: float
    runner_rpm: float
    power_mw: float
    cavitation_index: float
    unit_weight: float
    status: str = "active"

    def canonical_key(self) -> tuple[str, int, int, str]:
        return (self.unit_id, self.ts_ms, self.record_seq, self.shard_id)

    def net_head_raw(self) -> float:
        return self.head_upstream_m - self.head_downstream_m

    def is_finite_physical(self) -> bool:
        numeric_fields = (
            self.head_upstream_m,
            self.head_downstream_m,
            self.blade_pitch_deg,
            self.gate_opening_pct,
            self.runner_rpm,
            self.power_mw,
            self.cavitation_index,
            self.unit_weight,
        )
        if not all(math.isfinite(val) for val in numeric_fields):
            return False
        if self.ts_ms < 0 or self.record_seq < 0:
            return False
        if self.tidal_phase not in VALID_TIDAL_PHASES:
            return False
        if self.status not in VALID_STATUS_FLAGS:
            return False
        if self.gate_opening_pct < 0.0 or self.gate_opening_pct > 100.0:
            return False
        if self.runner_rpm < 0.0 or self.cavitation_index < 0.0 or self.unit_weight < 0.0:
            return False
        if self.blade_pitch_deg < -30.0 or self.blade_pitch_deg > 60.0:
            return False
        return True

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_id": self.unit_id,
            "ts_ms": self.ts_ms,
            "record_seq": self.record_seq,
            "shard_id": self.shard_id,
            "tidal_phase": self.tidal_phase,
            "head_upstream_m": self.head_upstream_m,
            "head_downstream_m": self.head_downstream_m,
            "blade_pitch_deg": self.blade_pitch_deg,
            "gate_opening_pct": self.gate_opening_pct,
            "runner_rpm": self.runner_rpm,
            "power_mw": self.power_mw,
            "cavitation_index": self.cavitation_index,
            "unit_weight": self.unit_weight,
            "status": self.status,
        }


@dataclass(frozen=True, slots=True)
class FeedIntakeReport:
    accepted: tuple[TurbineTelemetryRecord, ...]
    future_quarantined: tuple[TurbineTelemetryRecord, ...]
    malformed_rejected: tuple[dict[str, Any], ...]
    cutoff_ts_ms: int | None
    phase_counts: dict[str, int] = field(default_factory=dict)
    shard_slices: dict[str, tuple[TurbineTelemetryRecord, ...]] = field(default_factory=dict)

    def accepted_count(self) -> int:
        return len(self.accepted)

    def quarantine_count(self) -> int:
        return len(self.future_quarantined)

    def rejected_count(self) -> int:
        return len(self.malformed_rejected)
