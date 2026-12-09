from __future__ import annotations

import contextlib
import io
import json
import threading
import unittest
import urllib.request

from tidal_turbine_revert.cli import main as cli_main
from tidal_turbine_revert.coordinator import TidalStationCoordinator
from tidal_turbine_revert.http_api import TidalRouter, create_http_server
from tidal_turbine_revert.sluice_head_feed import build_synthetic_tidal_stream


class TestCliAndHttp(unittest.TestCase):
    def setUp(self) -> None:
        self.coordinator = TidalStationCoordinator.from_defaults(":memory:")
        self.router = TidalRouter(self.coordinator)

    def tearDown(self) -> None:
        self.coordinator.close()

    def test_router_healthz_and_routes_inventory(self) -> None:
        code, health = self.router.dispatch("GET", "/healthz")
        self.assertEqual(code, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["active_rule_version"], "tide-v1.0")

        rcode, routes = self.router.dispatch("GET", "/routes")
        self.assertEqual(rcode, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/v1/tidal/ingest", paths)
        self.assertIn("/api/v1/tidal/rollback", paths)

    def test_router_state_and_publish_rule_optimistic_lock(self) -> None:
        code, _ = self.router.dispatch("GET", "/api/v1/tidal/state")
        self.assertEqual(code, 200)

        bad_body = json.dumps({"rule_version": "tide-v2.0", "expected_lock_rev": 999}).encode("utf-8")
        c_code, c_body = self.router.dispatch("POST", "/api/v1/tidal/rules", bad_body)
        self.assertEqual(c_code, 409)
        self.assertEqual(c_body["error"], "conflict")

        ok_body = json.dumps({"rule_version": "tide-v2.0", "expected_lock_rev": 1}).encode("utf-8")
        o_code, o_body = self.router.dispatch("POST", "/api/v1/tidal/rules", ok_body)
        self.assertEqual(o_code, 200)
        self.assertEqual(o_body["snapshot"]["active_rule"]["rule_version"], "tide-v2.0")

    def test_router_ingest_idempotent_replay_and_rollback_flow(self) -> None:
        records = [r.to_dict() for r in build_synthetic_tidal_stream(12, rule_seed=5)]
        pub_body = json.dumps({"rule_version": "tide-v2.1", "expected_lock_rev": 1}).encode("utf-8")
        self.assertEqual(self.router.dispatch("POST", "/api/v1/tidal/rules", pub_body)[0], 200)

        ingest_body = json.dumps(
            {
                "shard_id": "api-shard-1",
                "idempotency_key": "api-k1",
                "expected_lock_rev": 2,
                "records": records,
            }
        ).encode("utf-8")
        c1, r1 = self.router.dispatch("POST", "/api/v1/tidal/ingest", ingest_body)
        self.assertEqual(c1, 200)
        self.assertFalse(r1["deduplicated"])

        c2, r2 = self.router.dispatch("POST", "/api/v1/tidal/ingest", ingest_body)
        self.assertEqual(c2, 200)
        self.assertTrue(r2["deduplicated"])

        rb_body = json.dumps({"target_rule_version": "tide-v1.0", "expected_lock_rev": r1["lock_rev"]}).encode("utf-8")
        rb_code, rb_res = self.router.dispatch("POST", "/api/v1/tidal/rollback", rb_body)
        self.assertEqual(rb_code, 200)
        self.assertEqual(rb_res["rollback"]["restored_rule"]["rule_version"], "tide-v1.0")

    def test_router_retract_shard_and_unknown_route_404(self) -> None:
        records = [r.to_dict() for r in build_synthetic_tidal_stream(10, rule_seed=3)]
        ingest_body = json.dumps(
            {"shard_id": "retract-s1", "idempotency_key": "k-r1", "records": records}
        ).encode("utf-8")
        self.assertEqual(self.router.dispatch("POST", "/api/v1/tidal/ingest", ingest_body)[0], 200)

        ret_body = json.dumps({"shard_id": "retract-s1"}).encode("utf-8")
        r_code, r_res = self.router.dispatch("POST", "/api/v1/tidal/retract", ret_body)
        self.assertEqual(r_code, 200)
        self.assertEqual(r_res["remaining_shard_count"], 0)

        u_code, u_res = self.router.dispatch("GET", "/api/v1/nonexistent")
        self.assertEqual(u_code, 404)
        self.assertEqual(u_res["error"], "not_found")

    def test_ephemeral_http_server_healthz_smoke(self) -> None:
        server = create_http_server("127.0.0.1", 0, self.coordinator)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2.0) as resp:
                self.assertEqual(resp.status, 200)
                payload = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(payload["status"], "ok")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)

    def test_cli_demo_and_fault_replay_exit_zero(self) -> None:
        buf_demo = io.StringIO()
        with contextlib.redirect_stdout(buf_demo):
            rc_demo = cli_main(["demo"])
        self.assertEqual(rc_demo, 0)
        self.assertTrue(json.loads(buf_demo.getvalue())["parity"]["passed"])

        buf_fault = io.StringIO()
        with contextlib.redirect_stdout(buf_fault):
            rc_fault = cli_main(["fault-replay"])
        self.assertEqual(rc_fault, 0)
        self.assertTrue(json.loads(buf_fault.getvalue())["passed"])

    def test_cli_bench_small_items_outputs_json(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "60"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["items"], 60)
        self.assertTrue(payload["parity_ok"])


if __name__ == "__main__":
    unittest.main()
