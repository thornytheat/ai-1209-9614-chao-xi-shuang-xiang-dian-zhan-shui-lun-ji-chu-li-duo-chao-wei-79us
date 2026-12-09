from __future__ import annotations

import random
import unittest

from tidal_turbine_revert.runner_power_sum import (
    RunnerAccumulator,
    accumulator_to_summary,
    empty_accumulator,
    fold_masked_samples,
    fold_shards_tree,
    merge_accumulators,
    reduce_in_microbatches,
    retract_shard_accumulator,
)
from tidal_turbine_revert.slack_tide_mask import TideTableRule, apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed import (
    TurbineTelemetryRecord,
    build_synthetic_tidal_stream,
    slice_by_shard,
)


class TestRunnerPowerSum(unittest.TestCase):
    def setUp(self) -> None:
        self.rule = TideTableRule(rule_version="tide-v1.0", lock_rev=1)

    def test_single_micro_full_shuffle_shard_five_way_equivalence(self) -> None:
        stream = build_synthetic_tidal_stream(36, rule_seed=9, include_slack=True)
        full_samples = apply_slack_tide_mask(stream, self.rule).samples
        full_sum = accumulator_to_summary(
            fold_masked_samples(full_samples, rule_version=self.rule.rule_version)
        )

        # Single-item merge
        single_acc = empty_accumulator(self.rule.rule_version)
        for sample in full_samples:
            single_acc = merge_accumulators(
                single_acc,
                fold_masked_samples((sample,), rule_version=self.rule.rule_version),
            )
        single_sum = accumulator_to_summary(single_acc)

        # Micro-batch
        micro = reduce_in_microbatches(full_samples, batch_size=5, rule_version=self.rule.rule_version)
        micro_sum = accumulator_to_summary(
            fold_shards_tree([b.accumulator for b in micro], rule_version=self.rule.rule_version)
        )

        # Shuffled
        shuffled = list(stream)
        random.Random(123).shuffle(shuffled)
        shuf_samples = apply_slack_tide_mask(shuffled, self.rule).samples
        shuf_sum = accumulator_to_summary(
            fold_masked_samples(shuf_samples, rule_version=self.rule.rule_version)
        )

        # Multi-shard fold
        shards = slice_by_shard(stream)
        shard_accs = [
            fold_masked_samples(
                apply_slack_tide_mask(recs, self.rule).samples,
                rule_version=self.rule.rule_version,
            )
            for recs in shards.values()
        ]
        shard_sum = accumulator_to_summary(
            fold_shards_tree(shard_accs, rule_version=self.rule.rule_version)
        )

        for candidate in (single_sum, micro_sum, shuf_sum, shard_sum):
            self.assertEqual(candidate.active_count, full_sum.active_count)
            self.assertAlmostEqual(candidate.power_mean, full_sum.power_mean, places=12)
            self.assertAlmostEqual(candidate.head_variance, full_sum.head_variance, places=12)
            self.assertAlmostEqual(candidate.efficiency_ratio, full_sum.efficiency_ratio, places=12)

    def test_cross_shard_tree_merge_associativity_and_precision(self) -> None:
        stream = build_synthetic_tidal_stream(24, rule_seed=5)
        shards = list(slice_by_shard(stream).values())
        accs = [
            fold_masked_samples(apply_slack_tide_mask(s, self.rule).samples, rule_version=self.rule.rule_version)
            for s in shards
        ]
        left_to_right = accs[0]
        for acc in accs[1:]:
            left_to_right = merge_accumulators(left_to_right, acc)
        right_to_left = accs[-1]
        for acc in reversed(accs[:-1]):
            right_to_left = merge_accumulators(acc, right_to_left)
        s_ltr = accumulator_to_summary(left_to_right)
        s_rtl = accumulator_to_summary(right_to_left)
        self.assertAlmostEqual(s_ltr.head_variance, s_rtl.head_variance, places=14)
        self.assertAlmostEqual(s_ltr.power_mean, s_rtl.power_mean, places=14)

    def test_large_baseline_head_offset_avoids_cancellation(self) -> None:
        base = 1_000_000_000.0
        recs = [
            TurbineTelemetryRecord(
                unit_id=f"BULB-0{i}",
                ts_ms=1733700000000 + i * 1000,
                record_seq=i,
                shard_id="ebb-offset",
                tidal_phase="ebb",
                head_upstream_m=base + d,
                head_downstream_m=base + 1.0,
                blade_pitch_deg=14.0,
                gate_opening_pct=70.0,
                runner_rpm=74.0,
                power_mw=15.0 + d,
                cavitation_index=0.25,
                unit_weight=1.0,
                status="active",
            )
            for i, d in enumerate((3.0, 4.0, 5.0, 6.0))
        ]
        masked = apply_slack_tide_mask(recs, self.rule).samples
        summary = accumulator_to_summary(fold_masked_samples(masked, rule_version=self.rule.rule_version))
        self.assertAlmostEqual(summary.head_variance, 1.25, places=6)

    def test_empty_and_all_masked_accumulators_avoid_zero_division(self) -> None:
        empty_sum = accumulator_to_summary(empty_accumulator(self.rule.rule_version))
        self.assertEqual(empty_sum.active_count, 0)
        self.assertEqual(empty_sum.power_mean, 0.0)
        self.assertEqual(empty_sum.head_variance, 0.0)
        self.assertEqual(empty_sum.efficiency_ratio, 0.0)

    def test_retract_shard_accumulator_restores_exact_remaining_moments(self) -> None:
        stream_a = build_synthetic_tidal_stream(12, rule_seed=2, base_ts_ms=1733700000000)
        stream_b = [
            TurbineTelemetryRecord(
                unit_id=r.unit_id,
                ts_ms=r.ts_ms + 100_000,
                record_seq=r.record_seq + 100,
                shard_id="retract-target",
                tidal_phase=r.tidal_phase,
                head_upstream_m=r.head_upstream_m + 1.5,
                head_downstream_m=r.head_downstream_m,
                blade_pitch_deg=r.blade_pitch_deg,
                gate_opening_pct=r.gate_opening_pct,
                runner_rpm=r.runner_rpm,
                power_mw=r.power_mw + 4.0,
                cavitation_index=r.cavitation_index,
                unit_weight=r.unit_weight,
                status=r.status,
            )
            for r in build_synthetic_tidal_stream(10, rule_seed=5, base_ts_ms=1733700000000)
        ]
        acc_a = fold_masked_samples(apply_slack_tide_mask(stream_a, self.rule).samples, rule_version=self.rule.rule_version)
        acc_b = fold_masked_samples(apply_slack_tide_mask(stream_b, self.rule).samples, rule_version=self.rule.rule_version)
        merged = merge_accumulators(acc_a, acc_b)
        retracted = retract_shard_accumulator(merged, acc_b)
        sum_a = accumulator_to_summary(acc_a)
        sum_retracted = accumulator_to_summary(retracted)
        self.assertEqual(sum_retracted.active_count, sum_a.active_count)
        self.assertAlmostEqual(sum_retracted.power_mean, sum_a.power_mean, places=12)
        self.assertAlmostEqual(sum_retracted.head_variance, sum_a.head_variance, places=12)

    def test_cross_version_accumulator_merge_rejected(self) -> None:
        acc_v1 = empty_accumulator("tide-v1.0")
        acc_v2 = empty_accumulator("tide-v2.0")
        with self.assertRaises(ValueError):
            merge_accumulators(acc_v1, acc_v2)

    def test_accumulator_serialization_roundtrip(self) -> None:
        stream = build_synthetic_tidal_stream(10, rule_seed=3)
        acc = fold_masked_samples(apply_slack_tide_mask(stream, self.rule).samples, rule_version=self.rule.rule_version)
        restored = RunnerAccumulator.from_dict(acc.to_dict())
        self.assertEqual(restored, acc)


if __name__ == "__main__":
    unittest.main()
