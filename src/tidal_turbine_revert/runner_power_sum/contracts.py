from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class RunnerAccumulator:
    rule_version: str
    tidal_phase: str
    active_count: int
    masked_count: int
    weight_dec: str
    power_sum_dec: str
    net_head_sum_dec: str
    head_anchor_dec: str | None
    head_shifted_sum_dec: str
    head_shifted_sq_dec: str
    feature_sums_dec: tuple[str, str, str, str]
    shard_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "tidal_phase": self.tidal_phase,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "weight_dec": self.weight_dec,
            "power_sum_dec": self.power_sum_dec,
            "net_head_sum_dec": self.net_head_sum_dec,
            "head_anchor_dec": self.head_anchor_dec,
            "head_shifted_sum_dec": self.head_shifted_sum_dec,
            "head_shifted_sq_dec": self.head_shifted_sq_dec,
            "feature_sums_dec": list(self.feature_sums_dec),
            "shard_ids": list(self.shard_ids),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunnerAccumulator:
        f = tuple(str(x) for x in data["feature_sums_dec"])
        if len(f) != 4:
            raise ValueError("feature_sums_dec must have length 4")
        anchor = data["head_anchor_dec"]
        return cls(
            rule_version=str(data["rule_version"]),
            tidal_phase=str(data["tidal_phase"]),
            active_count=int(data["active_count"]),
            masked_count=int(data["masked_count"]),
            weight_dec=str(data["weight_dec"]),
            power_sum_dec=str(data["power_sum_dec"]),
            net_head_sum_dec=str(data["net_head_sum_dec"]),
            head_anchor_dec=None if anchor is None else str(anchor),
            head_shifted_sum_dec=str(data["head_shifted_sum_dec"]),
            head_shifted_sq_dec=str(data["head_shifted_sq_dec"]),
            feature_sums_dec=(f[0], f[1], f[2], f[3]),
            shard_ids=tuple(str(s) for s in data.get("shard_ids", ())),
        )


@dataclass(frozen=True, slots=True)
class RunnerPowerSummary:
    rule_version: str
    tidal_phase: str
    active_count: int
    masked_count: int
    total_weight: float
    power_mean: float
    net_head_mean: float
    head_variance: float
    efficiency_ratio: float
    weighted_feature_means: tuple[float, float, float, float]
    shard_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "tidal_phase": self.tidal_phase,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "total_weight": self.total_weight,
            "power_mean": self.power_mean,
            "net_head_mean": self.net_head_mean,
            "head_variance": self.head_variance,
            "efficiency_ratio": self.efficiency_ratio,
            "weighted_feature_means": list(self.weighted_feature_means),
            "shard_ids": list(self.shard_ids),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunnerPowerSummary:
        fm = tuple(float(x) for x in data["weighted_feature_means"])
        if len(fm) != 4:
            raise ValueError("weighted_feature_means must have length 4")
        return cls(
            rule_version=str(data["rule_version"]),
            tidal_phase=str(data["tidal_phase"]),
            active_count=int(data["active_count"]),
            masked_count=int(data["masked_count"]),
            total_weight=float(data["total_weight"]),
            power_mean=float(data["power_mean"]),
            net_head_mean=float(data["net_head_mean"]),
            head_variance=float(data["head_variance"]),
            efficiency_ratio=float(data["efficiency_ratio"]),
            weighted_feature_means=(fm[0], fm[1], fm[2], fm[3]),
            shard_ids=tuple(str(x) for x in data.get("shard_ids", ())),
        )


@dataclass(frozen=True, slots=True)
class ShardReductionBatch:
    shard_id: str
    rule_version: str
    accumulator: RunnerAccumulator
    summary: RunnerPowerSummary
    metadata: dict[str, Any] = field(default_factory=dict)
