from __future__ import annotations

import math
from typing import Sequence

from tidal_turbine_revert.runner_power_sum.contracts import RunnerPowerSummary

from .contracts import (
    BidirectionalModelState,
    PhaseRegressionParams,
    StepUpdateOutcome,
    StepperConfig,
    VersionEpochMismatchError,
)


def init_model_state(rule_version: str, lock_rev: int = 1) -> BidirectionalModelState:
    """Create a fresh bidirectional regression state bound to a calibration rule version."""
    return BidirectionalModelState(
        rule_version=rule_version,
        lock_rev=lock_rev,
        epoch_seq=0,
        ebb=PhaseRegressionParams(weights=(1.1, 0.25, 0.45, 0.12), bias=0.0, step_count=0),
        flood=PhaseRegressionParams(weights=(0.95, 0.20, 0.40, 0.10), bias=0.0, step_count=0),
    )


def predict_phase_power(params: PhaseRegressionParams, features: Sequence[float]) -> float:
    """Compute linear power prediction from normalized turbine feature vector."""
    if len(features) != 4:
        raise ValueError("expected 4 turbine features")
    dot = sum(w * x for w, x in zip(params.weights, features))
    return dot + params.bias


def rescaled_clip_vector(
    vec: Sequence[float],
    clip_norm: float,
) -> tuple[tuple[float, ...], float]:
    """Clip a gradient vector using max-abs rescaled Euclidean norm to prevent overflow/underflow."""
    if not vec:
        return (), 0.0
    max_abs = max(abs(v) for v in vec)
    if max_abs == 0.0:
        return tuple(0.0 for _ in vec), 0.0
    if not math.isfinite(max_abs):
        raise ValueError("non-finite gradient component encountered during norm clipping")

    scaled_sq = 0.0
    for val in vec:
        ratio = val / max_abs
        scaled_sq += ratio * ratio
    norm = max_abs * math.sqrt(scaled_sq)
    if clip_norm <= 0.0 or norm <= clip_norm:
        return tuple(float(v) for v in vec), norm

    factor = clip_norm / norm
    clipped = tuple(float(v * factor) for v in vec)
    return clipped, clip_norm


def compute_phase_gradient(
    params: PhaseRegressionParams,
    summary: RunnerPowerSummary,
    l2_penalty: float,
) -> tuple[tuple[float, float, float, float], float, float, float]:
    """Compute regularized MSE gradient on summary feature means for a directional tidal phase."""
    pred = predict_phase_power(params, summary.weighted_feature_means)
    residual = pred - summary.power_mean
    # Bound residual contribution relative to feature energy without distorting normal steps.
    grad_w = tuple(
        residual * summary.weighted_feature_means[d] + l2_penalty * params.weights[d]
        for d in range(4)
    )
    grad_b = residual
    return (grad_w[0], grad_w[1], grad_w[2], grad_w[3]), grad_b, pred, residual


def step_bidirectional_efficiency(
    state: BidirectionalModelState,
    summary: RunnerPowerSummary,
    config: StepperConfig,
) -> StepUpdateOutcome:
    """Perform one deterministic gradient update step on the matching tidal phase branch."""
    if summary.rule_version != state.rule_version:
        raise VersionEpochMismatchError(
            f"summary rule_version={summary.rule_version} does not match "
            f"model state rule_version={state.rule_version}"
        )

    if summary.tidal_phase not in {"ebb", "flood"}:
        return StepUpdateOutcome(
            prev_state=state,
            next_state=state,
            tidal_phase=summary.tidal_phase,
            prediction_mw=0.0,
            residual_mw=0.0,
            effective_lr=0.0,
            clipped_grad_norm=0.0,
            skipped_reason=f"non_directional_phase:{summary.tidal_phase}",
        )

    if summary.active_count <= 0 or summary.total_weight <= 0.0:
        return StepUpdateOutcome(
            prev_state=state,
            next_state=state,
            tidal_phase=summary.tidal_phase,
            prediction_mw=0.0,
            residual_mw=0.0,
            effective_lr=0.0,
            clipped_grad_norm=0.0,
            skipped_reason="no_active_samples",
        )

    current_branch = state.ebb if summary.tidal_phase == "ebb" else state.flood
    grad_w, grad_b, pred, residual = compute_phase_gradient(
        current_branch,
        summary,
        config.l2_penalty,
    )
    clipped_vec, clipped_norm = rescaled_clip_vector(
        (*grad_w, grad_b),
        config.clip_norm,
    )
    lr = config.base_lr * (config.decay_gamma ** current_branch.step_count)
    new_weights = tuple(
        current_branch.weights[d] - lr * clipped_vec[d] for d in range(4)
    )
    new_bias = current_branch.bias - lr * clipped_vec[4]
    updated_branch = PhaseRegressionParams(
        weights=(new_weights[0], new_weights[1], new_weights[2], new_weights[3]),
        bias=new_bias,
        step_count=current_branch.step_count + 1,
        last_grad_norm=clipped_norm,
    )

    if summary.tidal_phase == "ebb":
        next_state = BidirectionalModelState(
            rule_version=state.rule_version,
            lock_rev=state.lock_rev,
            epoch_seq=state.epoch_seq + 1,
            ebb=updated_branch,
            flood=state.flood,
        )
    else:
        next_state = BidirectionalModelState(
            rule_version=state.rule_version,
            lock_rev=state.lock_rev,
            epoch_seq=state.epoch_seq + 1,
            ebb=state.ebb,
            flood=updated_branch,
        )

    return StepUpdateOutcome(
        prev_state=state,
        next_state=next_state,
        tidal_phase=summary.tidal_phase,
        prediction_mw=pred,
        residual_mw=residual,
        effective_lr=lr,
        clipped_grad_norm=clipped_norm,
        skipped_reason=None,
    )


def step_bidirectional_batches(
    state: BidirectionalModelState,
    summaries: Sequence[RunnerPowerSummary],
    config: StepperConfig,
) -> tuple[BidirectionalModelState, list[StepUpdateOutcome]]:
    """Apply a sequence of phase summaries deterministically in canonical phase order."""
    ordered = sorted(summaries, key=lambda s: (s.tidal_phase, s.shard_ids))
    current = state
    outcomes: list[StepUpdateOutcome] = []
    for summary in ordered:
        outcome = step_bidirectional_efficiency(current, summary, config)
        outcomes.append(outcome)
        current = outcome.next_state
    return current, outcomes


def rebase_state_for_version(
    state: BidirectionalModelState,
    target_rule_version: str,
    target_lock_rev: int,
    *,
    reset_weights: bool = True,
) -> BidirectionalModelState:
    """Isolate stale accumulated weights when switching or rolling back calibration versions."""
    if reset_weights:
        return init_model_state(target_rule_version, lock_rev=target_lock_rev)
    return BidirectionalModelState(
        rule_version=target_rule_version,
        lock_rev=target_lock_rev,
        epoch_seq=state.epoch_seq,
        ebb=state.ebb,
        flood=state.flood,
    )
