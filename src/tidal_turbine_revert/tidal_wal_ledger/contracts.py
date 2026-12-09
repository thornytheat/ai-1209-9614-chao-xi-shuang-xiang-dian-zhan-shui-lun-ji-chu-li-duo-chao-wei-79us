from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from tidal_turbine_revert.ebb_flood_stepper.contracts import BidirectionalModelState
from tidal_turbine_revert.runner_power_sum.contracts import RunnerAccumulator, RunnerPowerSummary
from tidal_turbine_revert.slack_tide_mask.contracts import TideTableRule


class OptimisticLockConflict(RuntimeError):
    """Raised when expected_lock_rev does not match the persisted ledger revision."""


class IdempotencyMismatchError(ValueError):
    """Raised when an idempotency key is reused with a conflicting payload digest."""


class StaleVersionRejectedError(RuntimeError):
    """Raised when an operation targets a fenced or non-active tide-table version."""


class LedgerNotFoundError(LookupError):
    """Raised when a requested rule version or committed shard cannot be found."""


@dataclass(frozen=True, slots=True)
class LedgerSnapshot:
    active_rule: TideTableRule
    lock_rev: int
    model_state: BidirectionalModelState
    fenced_versions: tuple[str, ...]
    quarantined_shards: tuple[str, ...]
    committed_shard_count: int
    journal_mode: str
    generation_snapshot: dict[str, Any] | None = None
    open_alert_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_rule": self.active_rule.to_dict(),
            "lock_rev": self.lock_rev,
            "model_state": self.model_state.to_dict(),
            "fenced_versions": list(self.fenced_versions),
            "quarantined_shards": list(self.quarantined_shards),
            "committed_shard_count": self.committed_shard_count,
            "journal_mode": self.journal_mode,
            "generation_snapshot": self.generation_snapshot,
            "open_alert_count": self.open_alert_count,
        }


@dataclass(frozen=True, slots=True)
class ShardCommitOutcome:
    commit_id: int
    shard_id: str
    rule_version: str
    lock_rev: int
    deduplicated: bool
    payload_digest: str
    summary: RunnerPowerSummary
    model_state: BidirectionalModelState


@dataclass(frozen=True, slots=True)
class ShardRetractOutcome:
    retracted_shard_id: str
    rule_version: str
    lock_rev: int
    remaining_shard_count: int
    recomputed_accumulator: RunnerAccumulator
    recomputed_summary: RunnerPowerSummary


@dataclass(frozen=True, slots=True)
class VersionRollbackOutcome:
    previous_version: str
    restored_rule: TideTableRule
    restored_state: BidirectionalModelState
    lock_rev: int
    fenced_versions: tuple[str, ...]
    quarantined_shards: tuple[str, ...]
    quarantined_checkpoints: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "previous_version": self.previous_version,
            "restored_rule": self.restored_rule.to_dict(),
            "restored_state": self.restored_state.to_dict(),
            "lock_rev": self.lock_rev,
            "fenced_versions": list(self.fenced_versions),
            "quarantined_shards": list(self.quarantined_shards),
            "quarantined_checkpoints": self.quarantined_checkpoints,
        }
