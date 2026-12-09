from __future__ import annotations

import contextlib
import io
import json
import unittest

from tidal_turbine_revert.cli import main as cli_main
from tidal_turbine_revert.coordinator import TidalStationCoordinator
from tidal_turbine_revert.http_api import TidalRouter
from tidal_turbine_revert.reconciliation import (
    RepairLimits,
    ScopeInput,
    ShardNode,
    build_affected_scope,
    plan_repair_granularity,
)
from tidal_turbine_revert.reconciliation.workflow import make_shard_records
from tidal_turbine_revert.ebb_flood_stepper import StepperConfig, init_model_state, step_bidirectional_efficiency
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord
from tidal_turbine_revert.tidal_wal_ledger.contracts import StaleVersionRejectedError


BASE_TS = 1_733_700_000_000


class TestScopeJudgement(unittest.TestCase):
    def _nodes(self) -> list[ShardNode]:
        return [
            ShardNode("ebb-s1", phases=("ebb",), ts_min=BASE_TS, ts_max=BASE_TS + 9_000, record_count=10),
            ShardNode("ebb-s2", phases=("ebb",), ts_min=BASE_TS + 10_000, ts_max=BASE_TS + 19_000, record_count=10),
            ShardNode("ebb-s3-bad", phases=("ebb",), ts_min=BASE_TS + 20_000, ts_max=BASE_TS + 27_000, record_count=8),
            ShardNode("flood-s1", phases=("flood",), ts_min=BASE_TS + 40_000, ts_max=BASE_TS + 47_000, record_count=8),
        ]

    def test_coordinator_readonly_scope_preview_and_repair_alias_module(self) -> None:
        from tidal_turbine_revert import repair as repair_alias

        coordinator = TidalStationCoordinator.from_defaults(":memory:")
        try:
            recs = make_shard_records("prev-ebb-s1", "ebb", 6, base_ts_ms=BASE_TS, seed=1)
            preview = coordinator.judge_repair_scope(recs, trigger_shard_id="prev-ebb-s1", scope="auto")
            self.assertEqual(preview["active_rule_version"], "tide-v1.0")
            self.assertIn("prev-ebb-s1", preview["scope"]["shard_ids"])
            self.assertIn(preview["plan"]["selected_granularity"], {"shard", "segment", "station"})
            # Preview must not persist a run or checkpoint.
            self.assertEqual(coordinator.list_reconciliations(limit=10), [])
            self.assertTrue(hasattr(repair_alias, "ReconciliationEngine"))
        finally:
            coordinator.close()

    def test_segment_closure_groups_same_phase_neighbors_and_excludes_other_phase(self) -> None:
        scope = build_affected_scope(
            ScopeInput("retraction", ("ebb-s3-bad",), self._nodes()), RepairLimits(),
        )
        self.assertIn("ebb-s1", scope.shard_ids)
        self.assertIn("ebb-s2", scope.shard_ids)
        self.assertIn("ebb-s3-bad", scope.shard_ids)
        self.assertNotIn("flood-s1", scope.shard_ids)
        self.assertTrue(scope.segment_coupled)
        self.assertTrue(any(e.reason in {"label_family", "time_contiguity"} for e in scope.edges))

    def test_time_gap_splits_distinct_tide_runs(self) -> None:
        nodes = [
            ShardNode("ebb-s1", phases=("ebb",), ts_min=0, ts_max=9_000, record_count=10),
            ShardNode("ebb-s2", phases=("ebb",), ts_min=10**12, ts_max=10**12 + 9_000, record_count=10),
        ]
        scope = build_affected_scope(ScopeInput("retraction", ("ebb-s1",), nodes), RepairLimits(segment_gap_ms=60_000))
        self.assertEqual(scope.shard_ids, ("ebb-s1",))
        self.assertFalse(scope.segment_coupled)

    def test_shard_only_request_is_escalated_to_segment_when_coupled(self) -> None:
        nodes = self._nodes()
        scope = build_affected_scope(ScopeInput("retraction", ("ebb-s3-bad",), nodes), RepairLimits())
        plan = plan_repair_granularity(scope, all_nodes={n.shard_id: n for n in nodes},
                                       limits=RepairLimits(), requested="shard")
        self.assertEqual(plan.selected_granularity, "segment")
        self.assertEqual(plan.mandatory_floor, "segment")
        self.assertIn("shard_only_scope_rejected", plan.selection_reason)

    def test_isolated_shard_allows_shard_granularity(self) -> None:
        nodes = [ShardNode("lonely-shard", phases=("ebb",), ts_min=0, ts_max=1000, record_count=3)]
        scope = build_affected_scope(ScopeInput("retraction", ("lonely-shard",), nodes), RepairLimits())
        plan = plan_repair_granularity(scope, all_nodes={"lonely-shard": nodes[0]},
                                       limits=RepairLimits(), requested="auto")
        self.assertEqual(plan.selected_granularity, "shard")

    def test_budget_candidates_are_estimated_and_reported(self) -> None:
        limits = RepairLimits(deadline_ms=1.0, cost_per_record_ms=0.05, cost_per_shard_ms=1.0)
        est_ms, est_kib = limits.estimate(record_count=100, shard_count=4)
        self.assertGreater(est_ms, 0.0)
        self.assertGreater(est_kib, 0.0)
        nodes = self._nodes()
        scope = build_affected_scope(ScopeInput("manual_reconcile", (), nodes, scope_mode="station"), limits)
        plan = plan_repair_granularity(scope, all_nodes={n.shard_id: n for n in nodes},
                                       limits=limits, requested="station")
        self.assertEqual(plan.selected_granularity, "station")
        self.assertEqual(len(plan.candidates), 4)
        station = next(c for c in plan.candidates if c.granularity == "station")
        self.assertFalse(station.fits_deadline)


class TestRetractionRepair(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = TidalStationCoordinator.from_defaults(":memory:")
        self.router = TidalRouter(self.coordinator)
        self.s1 = make_shard_records("ebb-s1", "ebb", 10, base_ts_ms=BASE_TS, seed=1)
        self.s2 = make_shard_records("ebb-s2", "ebb", 10, base_ts_ms=BASE_TS, start_offset_ms=10_000, seed=2)
        self.flood = make_shard_records("flood-s1", "flood", 8, base_ts_ms=BASE_TS, start_offset_ms=40_000, seed=3)
        self.bad = make_shard_records("ebb-s3", "ebb", 8, base_ts_ms=BASE_TS, start_offset_ms=20_000, seed=4, faulty=True)
        self.coordinator.ingest_and_step(self.s1, shard_id="ebb-s1", idempotency_key="k-s1")
        self.coordinator.ingest_and_step(self.s2, shard_id="ebb-s2", idempotency_key="k-s2")
        self.coordinator.ingest_and_step(self.flood, shard_id="flood-s1", idempotency_key="k-flood")
        self.bad_ingest = self.coordinator.ingest_and_step(self.bad, shard_id="ebb-s3", idempotency_key="k-bad")

    def tearDown(self) -> None:
        self.coordinator.close()

    def _replay_surviving_weights(self) -> tuple[tuple[float, ...], int, tuple[float, ...], int]:
        """Independent canonical replay of the COMMITTED directional reductions after retraction."""
        rows = self.coordinator._ledger.list_phase_reductions("tide-v1.0", status="COMMITTED")  # noqa: SLF001
        state = init_model_state("tide-v1.0", 1)
        cfg = StepperConfig()
        for row in rows:
            state = step_bidirectional_efficiency(state, row["summary"], cfg).next_state
        return state.ebb.weights, state.ebb.step_count, state.flood.weights, state.flood.step_count

    def test_faulty_ingest_persisted_open_alert(self) -> None:
        alerts = self.coordinator.list_alerts(status="OPEN")
        fault_keys = {a["alert_key"] for a in alerts if "ebb-s3" in a["shard_ids"]}
        self.assertTrue(fault_keys)
        self.assertTrue(any(a["alert_type"] == "cavitation_drift" for a in alerts))
        self.assertTrue(any(not a["passed"] for a in self.bad_ingest["drift_assessments"]))

    def test_retract_rebuilds_weights_snapshot_and_corrects_alerts(self) -> None:
        stale_state = self.coordinator.get_state()["snapshot"]["model_state"]
        stale_ebb_weights = tuple(stale_state["ebb"]["weights"])

        result = self.coordinator.retract_shard("ebb-s3", reason="late_shard_withdrawal")
        repair = result["reconciliation"]

        self.assertEqual(result["remaining_shard_count"], 3)
        scope_ids = set(repair["scope"]["shard_ids"])
        self.assertEqual(scope_ids, {"ebb-s1", "ebb-s2", "ebb-s3"})
        self.assertNotIn("flood-s1", scope_ids)
        self.assertEqual(repair["plan"]["selected_granularity"], "segment")
        self.assertTrue(repair["within_limits"])

        # Weights are the deterministic replay of the surviving chain, not the stale checkpoint.
        live_state = self.coordinator.get_state()["snapshot"]["model_state"]
        exp_ebb_w, exp_ebb_steps, exp_flood_w, exp_flood_steps = self._replay_surviving_weights()
        self.assertEqual(live_state["ebb"]["step_count"], exp_ebb_steps)
        self.assertEqual(live_state["flood"]["step_count"], exp_flood_steps)
        for got, want in zip(live_state["ebb"]["weights"], exp_ebb_w):
            self.assertAlmostEqual(got, want, places=12)
        for got, want in zip(live_state["flood"]["weights"], exp_flood_w):
            self.assertAlmostEqual(got, want, places=12)
        self.assertNotEqual(tuple(live_state["ebb"]["weights"]), stale_ebb_weights)

        # Full aggregate matches the ledger's independent surviving-shard recomputation.
        ledger_summary = result["recomputed_summary"]
        self.assertAlmostEqual(repair["summary"]["power_mean"], ledger_summary["power_mean"], places=9)
        self.assertAlmostEqual(repair["summary"]["total_weight"], ledger_summary["total_weight"], places=9)
        self.assertEqual(repair["summary"]["active_count"], ledger_summary["active_count"])

        # Generation snapshot is persisted and exposed in state.
        state = self.coordinator.get_state()
        self.assertIsNotNone(state["generation_snapshot"])
        self.assertEqual(state["generation_snapshot"]["digest"], repair["evidence_digest"])
        self.assertEqual(state["snapshot"]["model_state"]["ebb"]["weights"], live_state["ebb"]["weights"])

        # Old alert conclusion is corrected and no OPEN alert references the withdrawn shard.
        corrected = {c["alert_key"] for c in repair["alerts"]["corrected"]}
        fault_alert_key = self.bad_ingest["alerts_raised"][0]
        self.assertIn(fault_alert_key, corrected)
        open_alerts = self.coordinator.list_alerts(status="OPEN")
        self.assertFalse(any("ebb-s3" in a["shard_ids"] for a in open_alerts))
        corrected_row = self.coordinator._ledger.get_alert(fault_alert_key)  # noqa: SLF001
        self.assertEqual(corrected_row["status"], "CORRECTED")
        self.assertEqual(corrected_row["reconciliation_id"], repair["run_id"])

        # Evidence trail exists with digest and resource metering.
        kinds = {item["kind"] for item in repair["evidence"]}
        self.assertIn("scope_decision", kinds)
        self.assertIn("canonical_rebuild", kinds)
        self.assertIn("alert_correction", kinds)
        self.assertIn("resource_guard", kinds)
        self.assertGreater(repair["elapsed_ms"], 0.0)
        self.assertGreater(repair["peak_kib"], 0.0)

    def test_idempotent_reconcile_rerun_does_not_add_runs_or_mutate(self) -> None:
        first = self.coordinator.reconcile(idempotency_key="repair-key-1", scope="station")
        runs_after_first = self.coordinator.list_reconciliations(limit=100)
        second = self.coordinator.reconcile(idempotency_key="repair-key-1", scope="station")
        self.assertTrue(second["deduplicated"])
        self.assertEqual(second["run_id"], first["run_id"])
        self.assertEqual(second["evidence_digest"], first["evidence_digest"])
        runs_after_second = self.coordinator.list_reconciliations(limit=100)
        self.assertEqual(len(runs_after_first), len(runs_after_second))

    def test_record_level_duplicates_are_not_counted_twice(self) -> None:
        records = self.s1 + self.s1  # exact duplicate canonical records
        report = self.coordinator.reconcile(records, idempotency_key="dup-records", scope="station")
        self.assertGreaterEqual(report["counts"]["duplicate_records_skipped"], len(self.s1))
        clean_once = self.coordinator.reconcile(self.s1, idempotency_key="clean-once", scope="station")
        self.assertEqual(report["summary"]["active_count"], clean_once["summary"]["active_count"])
        self.assertAlmostEqual(report["summary"]["total_weight"], clean_once["summary"]["total_weight"], places=10)

    def test_conflicting_duplicate_payload_is_rejected(self) -> None:
        duplicate = self.s1[0].to_dict()
        duplicate["power_mw"] = 999.0
        conflicting = TurbineTelemetryRecord(**duplicate)
        with self.assertRaises(ValueError):
            self.coordinator.reconcile(self.s1 + [conflicting],
                                       idempotency_key="conflict-dup", scope="station")


class TestBackfillAndVersionIsolation(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = TidalStationCoordinator.from_defaults(":memory:")
        self.router = TidalRouter(self.coordinator)
        self.base = BASE_TS

    def tearDown(self) -> None:
        self.coordinator.close()

    def test_active_old_data_backfill_enters_full_result_and_rerun_dedups(self) -> None:
        first = make_shard_records("bf-ebb-s1", "ebb", 8, base_ts_ms=self.base, seed=1)
        self.coordinator.ingest_and_step(first, shard_id="bf-ebb-s1", idempotency_key="bf-k1")
        old = make_shard_records("bf-ebb-old", "ebb", 6, base_ts_ms=self.base - 86_400_000, seed=2)

        before_count = self.coordinator.get_state()["snapshot"]["committed_shard_count"]
        bf = self.coordinator.backfill_records(old, shard_id="bf-ebb-old", idempotency_key="bf-k-old")
        self.assertTrue(bf["committed"])
        self.assertFalse(bf["cross_version"])
        self.assertEqual(self.coordinator.get_state()["snapshot"]["committed_shard_count"], before_count + 1)

        replay = self.coordinator.backfill_records(old, shard_id="bf-ebb-old", idempotency_key="bf-k-old")
        self.assertTrue(replay["deduplicated"])
        self.assertEqual(self.coordinator.get_state()["snapshot"]["committed_shard_count"], before_count + 1)

        report = self.coordinator.reconcile(idempotency_key="bf-repair", scope="station")
        self.assertIn("bf-ebb-old", report["summary"]["shard_ids"])
        self.assertGreater(report["output_totals"]["active_count"], 0)

    def test_cross_version_backfill_routes_to_old_version_and_never_writes_active(self) -> None:
        self.coordinator.publish_rule(
            rule_version="tide-v2-test", ebb_head_scale=1.3,
            expected_lock_rev=1,
        )
        active_rev = self.coordinator.get_state()["snapshot"]["lock_rev"]
        old_v1 = make_shard_records("v1-historic", "ebb", 5, base_ts_ms=self.base - 2 * 86_400_000, seed=5)

        routed = self.coordinator.backfill_records(
            old_v1, shard_id="v1-historic", idempotency_key="v1-bf-k", source_rule_version="tide-v1.0",
        )
        self.assertTrue(routed["cross_version"])
        self.assertEqual(routed["target_rule_version"], "tide-v1.0")
        self.assertEqual(routed["active_rule_version"], "tide-v2-test")

        state = self.coordinator.get_state()
        self.assertEqual(state["snapshot"]["active_rule"]["rule_version"], "tide-v2-test")
        self.assertEqual(state["snapshot"]["lock_rev"], active_rev)  # active revision untouched

        v1_snapshot = self.coordinator._ledger.get_latest_generation_snapshot("tide-v1.0")  # noqa: SLF001
        self.assertIsNotNone(v1_snapshot)
        self.assertIn("v1-historic", v1_snapshot["summary"]["shard_ids"])

        # Rollback to v1 rebuilds from the routed backfill and the active state converges.
        rb = self.coordinator.rollback_version(
            "tide-v1.0", expected_lock_rev=state["snapshot"]["lock_rev"], reason="test rollback",
        )
        self.assertEqual(rb["rollback"]["restored_rule"]["rule_version"], "tide-v1.0")
        self.assertIn("tide-v2-test", rb["rollback"]["fenced_versions"])
        self.assertGreater(rb["reconciliation"]["summary"]["active_count"], 0)

    def test_fenced_version_backfill_refused_with_alert_evidence_and_http_422(self) -> None:
        self.coordinator.publish_rule(rule_version="tide-v2-fence", expected_lock_rev=1)
        st = self.coordinator.get_state()
        self.coordinator.rollback_version("tide-v1.0", expected_lock_rev=st["snapshot"]["lock_rev"])

        late = [r.to_dict() for r in make_shard_records("v2-late", "ebb", 4, seed=9)]
        with self.assertRaises(StaleVersionRejectedError):
            self.coordinator.backfill_records(
                late, shard_id="v2-late", idempotency_key="v2-late-k",
                source_rule_version="tide-v2-fence",
            )
        mismatch = [a for a in self.coordinator.list_alerts() if a["alert_type"] == "backfill_version_mismatch"]
        self.assertTrue(mismatch)
        self.assertEqual(mismatch[0]["status"], "OPEN")
        events = [e["event_type"] for e in self.coordinator._ledger.list_audit_events(limit=50)]  # noqa: SLF001
        self.assertIn("BACKFILL_BLOCKED", events)

        code, body = self.router.dispatch(
            "POST", "/api/v1/tidal/backfill",
            json.dumps({"shard_id": "v2-late-http", "idempotency_key": "v2-late-http-k",
                        "source_rule_version": "tide-v2-fence", "records": late}).encode(),
        )
        self.assertEqual(code, 422)
        self.assertEqual(body["error"], "stale_version")

    def test_unknown_version_backfill_raises_not_found(self) -> None:
        with self.assertRaises(Exception):
            self.coordinator.backfill_records(
                make_shard_records("x", "ebb", 2), shard_id="x", idempotency_key="x-k",
                source_rule_version="tide-does-not-exist",
            )


class TestHttpAndCliSurface(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = TidalStationCoordinator.from_defaults(":memory:")
        self.router = TidalRouter(self.coordinator)

    def tearDown(self) -> None:
        self.coordinator.close()

    def test_reconcile_alerts_and_runs_endpoints(self) -> None:
        records = [r.to_dict() for r in make_shard_records("http-seg-s1", "ebb", 8, seed=1)]
        code, body = self.router.dispatch(
            "POST", "/api/v1/tidal/reconcile",
            json.dumps({"records": records, "idempotency_key": "http-rec-1", "scope": "station"}).encode(),
        )
        self.assertEqual(code, 200)
        self.assertTrue(body["within_limits"])
        self.assertIn("scope", body)
        self.assertIn("plan", body)
        self.assertIn("evidence", body)

        code, body2 = self.router.dispatch(
            "POST", "/api/v1/tidal/repair",
            json.dumps({"records": records, "idempotency_key": "http-rec-1", "scope": "station"}).encode(),
        )
        self.assertEqual(code, 200)
        self.assertTrue(body2["deduplicated"])

        code, alerts_body = self.router.dispatch("GET", "/api/v1/tidal/alerts?limit=10")
        self.assertEqual(code, 200)
        self.assertIn("alerts", alerts_body)
        self.assertIn("open_count", alerts_body)

        code, runs_body = self.router.dispatch("GET", "/api/v1/tidal/reconciliations")
        self.assertEqual(code, 200)
        self.assertGreaterEqual(len(runs_body["runs"]), 1)

        code, routes = self.router.dispatch("GET", "/routes")
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/tidal/reconcile", paths)
        self.assertIn("/api/v1/tidal/backfill", paths)
        self.assertIn("/api/v1/tidal/alerts", paths)

    def test_cli_reconcile_demo_and_fuzz_exit_zero(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["reconcile"])
        self.assertEqual(rc, 0, buf.getvalue()[-2000:])
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["passed"])
        self.assertTrue(all(payload["checks"].values()))

        buf_fuzz = io.StringIO()
        with contextlib.redirect_stdout(buf_fuzz):
            rc_fuzz = cli_main(["fuzz", "--rounds", "3"])
        self.assertEqual(rc_fuzz, 0, buf_fuzz.getvalue()[-2000:])
        fuzz_payload = json.loads(buf_fuzz.getvalue())
        self.assertTrue(fuzz_payload["passed"])

        buf_alias = io.StringIO()
        with contextlib.redirect_stdout(buf_alias):
            rc_alias = cli_main(["repair"])
        self.assertEqual(rc_alias, 0, buf_alias.getvalue()[-2000:])
        self.assertTrue(json.loads(buf_alias.getvalue())["passed"])


class TestResourceGuardsAtScale(unittest.TestCase):
    def test_large_corpus_repair_holds_production_limits(self) -> None:
        coordinator = TidalStationCoordinator.from_defaults(":memory:")
        try:
            records = []
            for shard in range(30):
                records.extend(make_shard_records(
                    f"scale-ebb-s{shard % 15}", "ebb" if shard % 2 == 0 else "flood",
                    50, base_ts_ms=BASE_TS + shard * 100_000, start_offset_ms=shard * 1000,
                    seed=shard,
                ))
            report = coordinator.reconcile(records, idempotency_key="scale-repair", scope="station")
            self.assertGreater(report["counts"]["valid_records"], 1000)
            self.assertTrue(report["within_time_limit"], f"elapsed={report['elapsed_ms']}")
            self.assertTrue(report["within_memory_limit"], f"peak={report['peak_kib']}")
            self.assertLess(report["elapsed_ms"], 5000.0)
            self.assertLess(report["peak_kib"], 262_144.0)
            self.assertTrue(report["evidence_digest"])
        finally:
            coordinator.close()


if __name__ == "__main__":
    unittest.main()
