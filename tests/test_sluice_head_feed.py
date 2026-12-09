from __future__ import annotations

import random
import unittest

from tidal_turbine_revert.sluice_head_feed import (
    FeedValidationError,
    TurbineTelemetryRecord,
    build_synthetic_tidal_stream,
    canonicalize_records,
    ingest_telemetry_batch,
    parse_telemetry_record,
    slice_by_shard,
    slice_by_tidal_phase,
)


def _sample_dict(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "unit_id": "BULB-01",
        "ts_ms": 1733700001000,
        "record_seq": 1,
        "shard_id": "ebb-s1",
        "tidal_phase": "ebb",
        "head_upstream_m": 6.4,
        "head_downstream_m": 2.3,
        "blade_pitch_deg": 15.0,
        "gate_opening_pct": 72.0,
        "runner_rpm": 76.0,
        "power_mw": 18.5,
        "cavitation_index": 0.28,
        "unit_weight": 1.0,
        "status": "active",
    }
    base.update(overrides)
    return base


class TestSluiceHeadFeed(unittest.TestCase):
    def test_parse_valid_ebb_and_flood_records(self) -> None:
        ebb = parse_telemetry_record(_sample_dict(tidal_phase="ebb"))
        flood = parse_telemetry_record(
            _sample_dict(
                unit_id="BULB-02",
                tidal_phase="flood",
                head_upstream_m=2.1,
                head_downstream_m=5.8,
            )
        )
        self.assertEqual(ebb.tidal_phase, "ebb")
        self.assertAlmostEqual(ebb.net_head_raw(), 4.1)
        self.assertEqual(flood.tidal_phase, "flood")
        self.assertAlmostEqual(flood.net_head_raw(), -3.7)

    def test_rejects_non_finite_and_out_of_bounds_fields(self) -> None:
        for bad in (
            _sample_dict(head_upstream_m=float("nan")),
            _sample_dict(power_mw=float("inf")),
            _sample_dict(gate_opening_pct=120.0),
            _sample_dict(unit_weight=-0.5),
            _sample_dict(tidal_phase="surge"),
            _sample_dict(ts_ms=True),
        ):
            with self.assertRaises(FeedValidationError):
                parse_telemetry_record(bad)

    def test_causal_cutoff_quarantines_future_tidal_observations(self) -> None:
        cutoff = 1733700010000
        rows = [
            _sample_dict(ts_ms=cutoff - 2000, record_seq=1),
            _sample_dict(ts_ms=cutoff, record_seq=2),
            _sample_dict(ts_ms=cutoff + 1, record_seq=3),
            _sample_dict(ts_ms=cutoff + 60000, record_seq=4),
        ]
        report = ingest_telemetry_batch(rows, cutoff_ts_ms=cutoff)
        self.assertEqual(report.accepted_count(), 2)
        self.assertEqual(report.quarantine_count(), 2)
        self.assertTrue(all(r.ts_ms <= cutoff for r in report.accepted))
        self.assertTrue(all(r.ts_ms > cutoff for r in report.future_quarantined))

    def test_canonical_ordering_invariant_under_shuffle(self) -> None:
        stream = build_synthetic_tidal_stream(24, rule_seed=7)
        shuffled = list(stream)
        random.Random(99).shuffle(shuffled)
        self.assertEqual(canonicalize_records(stream), canonicalize_records(shuffled))

    def test_slice_by_phase_and_shard_determinism(self) -> None:
        stream = build_synthetic_tidal_stream(18, include_slack=True)
        ebb_only = slice_by_tidal_phase(stream, "ebb")
        self.assertTrue(ebb_only)
        self.assertTrue(all(r.tidal_phase == "ebb" for r in ebb_only))
        shards = slice_by_shard(stream)
        self.assertEqual(sum(len(v) for v in shards.values()), len(stream))
        for shard_name, recs in shards.items():
            self.assertTrue(all(r.shard_id == shard_name for r in recs))

    def test_synthetic_stream_generation_with_slack_and_future_leak(self) -> None:
        stream = build_synthetic_tidal_stream(20, include_slack=True, include_future_leak=True)
        self.assertEqual(len(stream), 20)
        self.assertIsInstance(stream[0], TurbineTelemetryRecord)
        self.assertTrue(any(r.tidal_phase == "slack" for r in stream))
        self.assertGreater(stream[-1].ts_ms - stream[-2].ts_ms, 100_000)


if __name__ == "__main__":
    unittest.main()
