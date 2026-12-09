from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from tidal_turbine_revert.runner_power_sum.contracts import RunnerPowerSummary


@dataclass(frozen=True, slots=True)
class ParityProbeResult:
    passed: bool
    rule_version: str
    item_count: int
    active_count: int
    masked_count: int
    single_vs_full_diff: float
    micro_vs_full_diff: float
    shuffle_vs_full_diff: float
    shard_tree_vs_full_diff: float
    full_summary: RunnerPowerSummary

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "rule_version": self.rule_version,
            "item_count": self.item_count,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "single_vs_full_diff": self.single_vs_full_diff,
            "micro_vs_full_diff": self.micro_vs_full_diff,
            "shuffle_vs_full_diff": self.shuffle_vs_full_diff,
            "shard_tree_vs_full_diff": self.shard_tree_vs_full_diff,
            "full_summary": self.full_summary.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class RollbackIsolationProbeResult:
    passed: bool
    baseline_version: str
    corrupted_version: str
    restored_version: str
    stale_accumulator_rejected: bool
    stale_model_rejected: bool
    clean_replay_parity: bool
    lock_rev: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "baseline_version": self.baseline_version,
            "corrupted_version": self.corrupted_version,
            "restored_version": self.restored_version,
            "stale_accumulator_rejected": self.stale_accumulator_rejected,
            "stale_model_rejected": self.stale_model_rejected,
            "clean_replay_parity": self.clean_replay_parity,
            "lock_rev": self.lock_rev,
        }


@dataclass(frozen=True, slots=True)
class LinearBenchReport:
    items: int
    elapsed_ms: float
    peak_kib: float
    throughput_items_per_sec: float
    parity_ok: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "items": self.items,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "peak_kib": round(self.peak_kib, 2),
            "throughput_items_per_sec": round(self.throughput_items_per_sec, 1),
            "parity_ok": self.parity_ok,
        }
