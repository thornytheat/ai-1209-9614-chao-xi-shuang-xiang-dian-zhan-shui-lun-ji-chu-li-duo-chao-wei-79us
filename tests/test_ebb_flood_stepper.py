from __future__ import annotations

import math
import unittest

from tidal_turbine_revert.ebb_flood_stepper import (
    BidirectionalModelState,
    StepperConfig,
    VersionEpochMismatchError,
    init_model_state,
    predict_phase_power,
    rebase_state_for_version,
    rescaled_clip_vector,
    step_bidirectional_batches,
    step_bidirectional_efficiency,
)
from tidal_turbine_revert.runner_power_sum import RunnerPowerSummary


def _mk_summary(
    *,
    rule_version: str = "tide-v1.0",
    phase: str = "ebb",
    active_count: int = 8,
    total_weight: float = 8.0,
    power_mean: float = 16.5,
    features: tuple[float, float, float, float] = (3.4, 0.95, 0.72, 1.4),
) -> RunnerPowerSummary:
    return RunnerPowerSummary(
        rule_version=rule_version,
        tidal_phase=phase,
        active_count=active_count,
        masked_count=2,
        total_weight=total_weight,
        power_mean=power_mean,
        net_head_mean=features[0],
        head_variance=0.4,
        efficiency_ratio=power_mean / max(features[0], 1e-6),
        weighted_feature_means=features,
        shard_ids=(f"{phase}-s1",),
    )


class TestEbbFloodStepper(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = StepperConfig()
        self.state = init_model_state("tide-v1.0", lock_rev=1)

    def test_ebb_and_flood_branches_update_independently(self) -> None:
        ebb_out = step_bidirectional_efficiency(self.state, _mk_summary(phase="ebb"), self.cfg)
        self.assertIsNone(ebb_out.skipped_reason)
        self.assertEqual(ebb_out.next_state.ebb.step_count, 1)
        self.assertEqual(ebb_out.next_state.flood, self.state.flood)

        flood_out = step_bidirectional_efficiency(
            ebb_out.next_state,
            _mk_summary(phase="flood", power_mean=13.5),
            self.cfg,
        )
        self.assertEqual(flood_out.next_state.ebb, ebb_out.next_state.ebb)
        self.assertEqual(flood_out.next_state.flood.step_count, 1)
        self.assertEqual(flood_out.next_state.epoch_seq, 2)

    def test_zero_active_or_slack_summary_skips_weight_mutation(self) -> None:
        slack_out = step_bidirectional_efficiency(
            self.state,
            _mk_summary(phase="slack", active_count=0, total_weight=0.0),
            self.cfg,
        )
        self.assertEqual(slack_out.next_state, self.state)
        self.assertIsNotNone(slack_out.skipped_reason)

        zero_out = step_bidirectional_efficiency(
            self.state,
            _mk_summary(phase="ebb", active_count=0, total_weight=0.0),
            self.cfg,
        )
        self.assertEqual(zero_out.next_state, self.state)
        self.assertEqual(zero_out.skipped_reason, "no_active_samples")

    def test_extreme_gradient_clipping_rescaled_norm_no_overflow(self) -> None:
        clipped, norm = rescaled_clip_vector([3e200, 4e200, 0.0, 0.0], clip_norm=5.0)
        self.assertEqual(norm, 5.0)
        self.assertTrue(all(math.isfinite(v) for v in clipped))
        self.assertAlmostEqual(math.hypot(clipped[0], clipped[1]), 5.0, places=9)

    def test_mismatched_rule_version_rejected_by_stepper(self) -> None:
        with self.assertRaises(VersionEpochMismatchError):
            step_bidirectional_efficiency(
                self.state,
                _mk_summary(rule_version="tide-v2.0"),
                self.cfg,
            )

    def test_phase_decay_schedule_reduces_effective_lr(self) -> None:
        s1 = step_bidirectional_efficiency(self.state, _mk_summary(phase="ebb"), self.cfg)
        s2 = step_bidirectional_efficiency(s1.next_state, _mk_summary(phase="ebb"), self.cfg)
        self.assertGreater(s1.effective_lr, s2.effective_lr)

    def test_rebase_state_isolates_weights_on_version_switch(self) -> None:
        updated, _ = step_bidirectional_batches(
            self.state,
            [_mk_summary(phase="ebb"), _mk_summary(phase="flood")],
            self.cfg,
        )
        self.assertGreater(predict_phase_power(updated.ebb, (3.0, 0.9, 0.7, 1.3)), 0.0)
        rebased = rebase_state_for_version(updated, "tide-v2.0", 4, reset_weights=True)
        self.assertEqual(rebased.rule_version, "tide-v2.0")
        self.assertEqual(rebased.lock_rev, 4)
        self.assertEqual(rebased.epoch_seq, 0)
        reloaded = BidirectionalModelState.from_dict(rebased.to_dict())
        self.assertEqual(reloaded, rebased)


if __name__ == "__main__":
    unittest.main()
