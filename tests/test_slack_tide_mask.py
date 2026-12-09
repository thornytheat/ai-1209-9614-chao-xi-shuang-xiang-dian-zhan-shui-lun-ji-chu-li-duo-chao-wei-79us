from __future__ import annotations

import math
import unittest

from tidal_turbine_revert.slack_tide_mask import (
    TideTableRule,
    apply_slack_tide_mask,
    mask_and_scale_record,
    safe_rescaled_norm,
    standardize_active_features,
)
from tidal_turbine_revert.sluice_head_feed import TurbineTelemetryRecord


def _mk_rec(
    *,
    unit_id: str = "BULB-01",
    seq: int = 1,
    phase: str = "ebb",
    head_up: float = 6.5,
    head_dn: float = 2.0,
    gate: float = 70.0,
    power: float = 19.0,
    weight: float = 1.0,
    status: str = "active",
) -> TurbineTelemetryRecord:
    return TurbineTelemetryRecord(
        unit_id=unit_id,
        ts_ms=1733700000000 + seq * 1000,
        record_seq=seq,
        shard_id=f"{phase}-s1",
        tidal_phase=phase,
        head_upstream_m=head_up,
        head_downstream_m=head_dn,
        blade_pitch_deg=14.0,
        gate_opening_pct=gate,
        runner_rpm=75.0 if status == "active" else 0.0,
        power_mw=power,
        cavitation_index=0.25,
        unit_weight=weight,
        status=status,
    )


class TestSlackTideMask(unittest.TestCase):
    def setUp(self) -> None:
        self.rule = TideTableRule(rule_version="tide-v1.0", lock_rev=1)

    def test_slack_phase_and_closed_gate_masked_to_exact_zero(self) -> None:
        slack_rec = _mk_rec(seq=1, phase="slack", power=99.0, status="slack")
        closed_gate = _mk_rec(seq=2, phase="ebb", gate=3.0, power=88.0)
        low_head = _mk_rec(seq=3, phase="ebb", head_up=4.2, head_dn=3.7, power=77.0)
        for rec in (slack_rec, closed_gate, low_head):
            masked = mask_and_scale_record(rec, self.rule)
            self.assertFalse(masked.is_active)
            self.assertEqual(masked.effective_weight, 0.0)
            self.assertEqual(masked.power_mw, 0.0)
            self.assertEqual(masked.features, (0.0, 0.0, 0.0, 0.0))

    def test_padding_and_zero_weight_sentinels_never_leak_into_moments(self) -> None:
        active_only = [
            _mk_rec(seq=1, head_up=6.0, head_dn=2.0, power=16.0),
            _mk_rec(seq=2, head_up=7.2, head_dn=2.2, power=21.0),
        ]
        with_padding = active_only + [
            _mk_rec(seq=3, phase="ebb", head_up=999.0, head_dn=0.0, power=500.0, weight=0.0),
            _mk_rec(seq=4, phase="ebb", head_up=888.0, head_dn=0.0, power=400.0, status="padding"),
            _mk_rec(seq=5, phase="slack", head_up=777.0, head_dn=0.0, power=300.0, status="offline"),
        ]
        rep_clean = apply_slack_tide_mask(active_only, self.rule)
        rep_padded = apply_slack_tide_mask(with_padding, self.rule)
        self.assertEqual(rep_padded.active_count, 2)
        self.assertEqual(rep_padded.masked_count, 3)
        self.assertEqual(rep_clean.feature_means, rep_padded.feature_means)
        self.assertEqual(rep_clean.feature_variances, rep_padded.feature_variances)

    def test_large_elevation_offset_preserves_feature_variance(self) -> None:
        offset = 1e9
        recs = [
            _mk_rec(seq=1, head_up=offset + 4.0, head_dn=offset + 1.0, power=12.0),
            _mk_rec(seq=2, head_up=offset + 6.0, head_dn=offset + 1.0, power=20.0),
        ]
        rep = apply_slack_tide_mask(recs, self.rule)
        self.assertEqual(rep.active_count, 2)
        self.assertGreater(rep.feature_variances[0], 0.5)

    def test_zero_variance_constant_head_guarded_by_floor(self) -> None:
        identical = [
            _mk_rec(seq=1, head_up=6.0, head_dn=2.0, power=16.0),
            _mk_rec(seq=2, head_up=6.0, head_dn=2.0, power=16.0),
            _mk_rec(seq=3, head_up=6.0, head_dn=2.0, power=16.0),
        ]
        rep = apply_slack_tide_mask(identical, self.rule)
        standardized = standardize_active_features(rep, self.rule)
        self.assertEqual(len(standardized), 3)
        for sample in standardized:
            self.assertTrue(all(math.isfinite(x) for x in sample.features))
            self.assertEqual(sample.features, (0.0, 0.0, 0.0, 0.0))

    def test_extreme_micro_and_macro_rescaled_norm_stability(self) -> None:
        tiny = safe_rescaled_norm([3e-200, 4e-200])
        huge = safe_rescaled_norm([3e200, 4e200])
        self.assertTrue(math.isfinite(tiny) and math.isclose(tiny, 5e-200, rel_tol=1e-12))
        self.assertTrue(math.isfinite(huge) and math.isclose(huge, 5e200, rel_tol=1e-12))
        self.assertEqual(safe_rescaled_norm([0.0, 0.0]), 0.0)

    def test_standardize_active_features_keeps_masked_rows_zero(self) -> None:
        recs = [
            _mk_rec(seq=1, head_up=6.0, head_dn=2.0, power=15.0),
            _mk_rec(seq=2, head_up=7.5, head_dn=2.0, power=22.0),
            _mk_rec(seq=3, phase="slack", status="slack", power=0.0),
        ]
        rep = apply_slack_tide_mask(recs, self.rule)
        normed = standardize_active_features(rep, self.rule)
        slack_rows = [s for s in normed if not s.is_active]
        self.assertEqual(len(slack_rows), 1)
        self.assertEqual(slack_rows[0].features, (0.0, 0.0, 0.0, 0.0))


if __name__ == "__main__":
    unittest.main()
