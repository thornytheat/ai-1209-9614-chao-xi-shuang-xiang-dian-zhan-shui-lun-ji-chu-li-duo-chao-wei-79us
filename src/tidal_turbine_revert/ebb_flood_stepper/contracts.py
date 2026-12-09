from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class VersionEpochMismatchError(ValueError):
    """Raised when an efficiency gradient step receives a summary from a mismatched rule version."""


@dataclass(frozen=True, slots=True)
class StepperConfig:
    base_lr: float = 0.045
    decay_gamma: float = 0.985
    l2_penalty: float = 0.002
    clip_norm: float = 4.5
    variance_floor: float = 1e-9


@dataclass(frozen=True, slots=True)
class PhaseRegressionParams:
    weights: tuple[float, float, float, float] = (1.0, 0.25, 0.5, 0.15)
    bias: float = 0.0
    step_count: int = 0
    last_grad_norm: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "weights": list(self.weights),
            "bias": self.bias,
            "step_count": self.step_count,
            "last_grad_norm": self.last_grad_norm,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PhaseRegressionParams:
        w = tuple(float(x) for x in data["weights"])
        if len(w) != 4:
            raise ValueError("weights must have length 4")
        return cls(
            weights=(w[0], w[1], w[2], w[3]),
            bias=float(data["bias"]),
            step_count=int(data["step_count"]),
            last_grad_norm=float(data.get("last_grad_norm", 0.0)),
        )


@dataclass(frozen=True, slots=True)
class BidirectionalModelState:
    rule_version: str
    lock_rev: int
    epoch_seq: int
    ebb: PhaseRegressionParams
    flood: PhaseRegressionParams

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "lock_rev": self.lock_rev,
            "epoch_seq": self.epoch_seq,
            "ebb": self.ebb.to_dict(),
            "flood": self.flood.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BidirectionalModelState:
        return cls(
            rule_version=str(data["rule_version"]),
            lock_rev=int(data["lock_rev"]),
            epoch_seq=int(data["epoch_seq"]),
            ebb=PhaseRegressionParams.from_dict(data["ebb"]),
            flood=PhaseRegressionParams.from_dict(data["flood"]),
        )


@dataclass(frozen=True, slots=True)
class StepUpdateOutcome:
    prev_state: BidirectionalModelState
    next_state: BidirectionalModelState
    tidal_phase: str
    prediction_mw: float
    residual_mw: float
    effective_lr: float
    clipped_grad_norm: float
    skipped_reason: str | None = None
