from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from tidal_turbine_revert.head_revert_probe import (
    run_linear_bench_probe,
    verify_five_way_parity,
    verify_rollback_isolation,
)
from tidal_turbine_revert.slack_tide_mask import TideTableRule
from tidal_turbine_revert.sluice_head_feed import TurbineTelemetryRecord, build_synthetic_tidal_stream


class TestHeadRevertProbe(unittest.TestCase):
    def test_verify_five_way_parity_passes_on_mixed_tidal_stream(self) -> None:
        stream = build_synthetic_tidal_stream(45, rule_seed=14, include_slack=True)
        rule = TideTableRule(rule_version="tide-v1.0", lock_rev=1)
        res = verify_five_way_parity(stream, rule, micro_batch_size=4, shuffle_seed=17)
        self.assertTrue(res.passed)
        self.assertGreater(res.active_count, 0)
        self.assertGreater(res.masked_count, 0)
        self.assertLessEqual(res.single_vs_full_diff, 1e-12)
        self.assertLessEqual(res.micro_vs_full_diff, 1e-12)
        self.assertLessEqual(res.shuffle_vs_full_diff, 1e-12)
        self.assertLessEqual(res.shard_tree_vs_full_diff, 1e-12)

    def test_verify_five_way_parity_holds_under_large_head_offset(self) -> None:
        base = 5e8
        stream = [
            TurbineTelemetryRecord(
                unit_id=f"BULB-0{(i % 3) + 1}",
                ts_ms=1733700000000 + i * 1000,
                record_seq=i,
                shard_id=f"ebb-s{i // 4}",
                tidal_phase="ebb",
                head_upstream_m=base + 4.5 + 0.3 * (i % 5),
                head_downstream_m=base + 1.1,
                blade_pitch_deg=14.0,
                gate_opening_pct=68.0,
                runner_rpm=74.0,
                power_mw=15.0 + 0.7 * (i % 5),
                cavitation_index=0.25,
                unit_weight=1.0 + 0.2 * (i % 3),
                status="active",
            )
            for i in range(16)
        ]
        res = verify_five_way_parity(stream, TideTableRule(rule_version="tide-v1.0", lock_rev=1))
        self.assertTrue(res.passed)
        self.assertGreater(res.full_summary.head_variance, 0.0)

    def test_verify_rollback_isolation_cleans_stale_residuals(self) -> None:
        probe = verify_rollback_isolation(":memory:")
        self.assertTrue(probe.passed)
        self.assertTrue(probe.stale_accumulator_rejected)
        self.assertTrue(probe.stale_model_rejected)
        self.assertTrue(probe.clean_replay_parity)
        self.assertEqual(probe.restored_version, "tide-v1.0")

    def test_verify_rollback_isolation_on_file_wal_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "probe.sqlite3"
            probe = verify_rollback_isolation(db_path)
            self.assertTrue(probe.passed)

    def test_linear_bench_probe_small_slice_reports_valid_metrics(self) -> None:
        bench = run_linear_bench_probe(item_count=60)
        self.assertTrue(bench.parity_ok)
        self.assertEqual(bench.items, 60)
        self.assertGreater(bench.elapsed_ms, 0.0)
        self.assertGreater(bench.throughput_items_per_sec, 0.0)

    def test_parity_probe_handles_all_slack_batch_safely(self) -> None:
        slack_only = [
            TurbineTelemetryRecord(
                unit_id="BULB-01",
                ts_ms=1733700000000 + i * 1000,
                record_seq=i,
                shard_id="slack-s0",
                tidal_phase="slack",
                head_upstream_m=4.0,
                head_downstream_m=3.9,
                blade_pitch_deg=0.0,
                gate_opening_pct=0.0,
                runner_rpm=0.0,
                power_mw=0.0,
                cavitation_index=0.0,
                unit_weight=0.0,
                status="slack",
            )
            for i in range(6)
        ]
        res = verify_five_way_parity(slack_only, TideTableRule(rule_version="tide-v1.0", lock_rev=1))
        self.assertTrue(res.passed)
        self.assertEqual(res.active_count, 0)
        self.assertEqual(res.full_summary.power_mean, 0.0)


if __name__ == "__main__":
    unittest.main()
