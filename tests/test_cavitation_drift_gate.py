from __future__ import annotations

import unittest

from tidal_turbine_revert.cavitation_drift_gate import (
    CavitationPolicy,
    assess_drift_and_fence,
    attenuate_cavitation_outliers,
    create_version_fence,
    is_accumulator_fenced,
    is_model_state_fenced,
    record_rollback_fence,
)
from tidal_turbine_revert.ebb_flood_stepper import init_model_state
from tidal_turbine_revert.runner_power_sum import (
    accumulator_to_summary,
    fold_masked_samples,
)
from tidal_turbine_revert.slack_tide_mask import TideTableRule, apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed import TurbineTelemetryRecord


def _mk_rec(seq: int, *, cav: float = 0.25, power: float = 16.0, shard: str = "ebb-s1") -> TurbineTelemetryRecord:
    return TurbineTelemetryRecord(
        unit_id=f"BULB-0{(seq % 4) + 1}",
        ts_ms=1733700000000 + seq * 1000,
        record_seq=seq,
        shard_id=shard,
        tidal_phase="ebb",
        head_upstream_m=6.4,
        head_downstream_m=2.1,
        blade_pitch_deg=14.0,
        gate_opening_pct=70.0,
        runner_rpm=75.0,
        power_mw=power,
        cavitation_index=cav,
        unit_weight=1.0,
        status="active",
    )


class TestCavitationDriftGate(unittest.TestCase):
    def setUp(self) -> None:
        self.rule = TideTableRule(rule_version="tide-v1.0", lock_rev=1)
        self.policy = CavitationPolicy(cavitation_limit=0.72, residual_drift_limit=18.0)

    def test_cavitation_outlier_attenuation_downweights_spiking_units(self) -> None:
        records = [_mk_rec(1, cav=0.25), _mk_rec(2, cav=1.44)]
        adjusted, outliers = attenuate_cavitation_outliers(records, cavitation_limit=0.72)
        self.assertEqual(outliers, ["BULB-03"])
        self.assertEqual(adjusted[0].unit_weight, 1.0)
        self.assertLess(adjusted[1].unit_weight, 0.3)

    def test_drift_gate_recommends_rollback_on_excessive_cavitation(self) -> None:
        faulty = [_mk_rec(i, cav=1.35, power=65.0) for i in range(6)]
        acc = fold_masked_samples(apply_slack_tide_mask(faulty, self.rule).samples, rule_version="tide-v1.0", tidal_phase="ebb")
        summary = accumulator_to_summary(acc)
        fence = create_version_fence("tide-v1.0", 1)
        state = init_model_state("tide-v1.0", 1)
        assessment = assess_drift_and_fence(faulty, summary, state, fence, self.policy)
        self.assertFalse(assessment.passed)
        self.assertTrue(assessment.rollback_recommended)

    def test_fenced_version_accumulator_and_model_state_blocked(self) -> None:
        recs = [_mk_rec(1)]
        acc_v2 = fold_masked_samples(
            apply_slack_tide_mask(recs, TideTableRule(rule_version="tide-v2.0", lock_rev=2)).samples,
            rule_version="tide-v2.0",
            tidal_phase="ebb",
        )
        state_v2 = init_model_state("tide-v2.0", 2)
        fence = create_version_fence("tide-v2.0", 2)
        fence = record_rollback_fence(fence, ["tide-v2.0"], "tide-v1.0", 3, quarantined_shards=["ebb-s1"])

        acc_blocked, acc_reason = is_accumulator_fenced(acc_v2, fence)
        mod_blocked, mod_reason = is_model_state_fenced(state_v2, fence)
        self.assertTrue(acc_blocked)
        self.assertIn("tide-v2.0", str(acc_reason))
        self.assertTrue(mod_blocked)
        self.assertIn("tide-v2.0", str(mod_reason))

    def test_quarantined_shard_rejected_after_rollback(self) -> None:
        recs = [_mk_rec(1, shard="dirty-shard-9")]
        acc = fold_masked_samples(apply_slack_tide_mask(recs, self.rule).samples, rule_version="tide-v1.0", tidal_phase="ebb")
        fence = create_version_fence("tide-v1.0", 3, quarantined_shards=["dirty-shard-9"])
        blocked, reason = is_accumulator_fenced(acc, fence)
        self.assertTrue(blocked)
        self.assertIn("dirty-shard-9", str(reason))

    def test_clean_active_batch_passes_drift_gate(self) -> None:
        clean = [_mk_rec(i, cav=0.28, power=6.0) for i in range(6)]
        acc = fold_masked_samples(apply_slack_tide_mask(clean, self.rule).samples, rule_version="tide-v1.0", tidal_phase="ebb")
        summary = accumulator_to_summary(acc)
        fence = create_version_fence("tide-v1.0", 1)
        state = init_model_state("tide-v1.0", 1)
        assessment = assess_drift_and_fence(clean, summary, state, fence, self.policy)
        self.assertTrue(assessment.passed)
        self.assertFalse(assessment.rollback_recommended)

    def test_head_variance_spike_flags_drift_failure(self) -> None:
        recs = [
            _mk_rec(1, power=6.0),
            TurbineTelemetryRecord(
                unit_id="BULB-02",
                ts_ms=1733700002000,
                record_seq=2,
                shard_id="ebb-s1",
                tidal_phase="ebb",
                head_upstream_m=22.0,
                head_downstream_m=2.0,
                blade_pitch_deg=14.0,
                gate_opening_pct=70.0,
                runner_rpm=75.0,
                power_mw=6.0,
                cavitation_index=0.25,
                unit_weight=1.0,
                status="active",
            ),
        ]
        acc = fold_masked_samples(apply_slack_tide_mask(recs, self.rule).samples, rule_version="tide-v1.0", tidal_phase="ebb")
        summary = accumulator_to_summary(acc)
        fence = create_version_fence("tide-v1.0", 1)
        state = init_model_state("tide-v1.0", 1)
        assessment = assess_drift_and_fence(recs, summary, state, fence, self.policy)
        self.assertFalse(assessment.passed)
        self.assertTrue(any("head_variance_drift" in r for r in assessment.reasons))


if __name__ == "__main__":
    unittest.main()
