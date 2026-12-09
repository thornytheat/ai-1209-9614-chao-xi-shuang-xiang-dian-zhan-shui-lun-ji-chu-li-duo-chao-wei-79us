from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from tidal_turbine_revert.coordinator import TidalStationCoordinator
from tidal_turbine_revert.reconciliation.contracts import RepairLimitExceeded
from tidal_turbine_revert.sluice_head_feed.contracts import FeedValidationError
from tidal_turbine_revert.tidal_wal_ledger.contracts import (
    IdempotencyMismatchError,
    LedgerNotFoundError,
    OptimisticLockConflict,
    StaleVersionRejectedError,
)

ROUTE_TABLE: tuple[tuple[str, str, str], ...] = (
    ("GET", "/healthz", "Service liveness and active tide-table version"),
    ("GET", "/routes", "Registered HTTP endpoint directory"),
    ("GET", "/api/v1/tidal/state", "Active calibration snapshot, fence, generation snapshot, alerts and audit trail"),
    ("POST", "/api/v1/tidal/rules", "Publish a new tide-table rule calibration version"),
    ("POST", "/api/v1/tidal/ingest", "Ingest telemetry shard, reduce power features, and step model"),
    ("POST", "/api/v1/tidal/retract", "Retract a committed shard and synchronously rebuild weights, snapshot and alerts"),
    ("POST", "/api/v1/tidal/rollback", "Roll back tide-table rule version and isolate stale state"),
    ("POST", "/api/v1/tidal/reconcile", "Re-verify valid records, judge affected scope/granularity and repair all results"),
    ("POST", "/api/v1/tidal/repair", "Alias of /api/v1/tidal/reconcile"),
    ("POST", "/api/v1/tidal/repair-replay", "Alias of /api/v1/tidal/reconcile"),
    ("POST", "/api/v1/tidal/backfill", "Backfill old data with cross-version routing and idempotent commit"),
    ("GET", "/api/v1/tidal/alerts", "Query the corrected alert ledger (status/rule_version/limit)"),
    ("GET", "/api/v1/tidal/reconciliations", "List repair runs with scope, granularity and evidence summaries"),
)


class TidalRouter:
    """In-process JSON router backing ThreadingHTTPServer endpoints."""

    def __init__(self, coordinator: TidalStationCoordinator) -> None:
        self._coordinator = coordinator

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        parsed_url = urlparse(raw_path)
        path = parsed_url.path
        query = parse_qs(parsed_url.query)
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            state = self._coordinator.get_state()
            snap = state["snapshot"]
            return HTTPStatus.OK, {
                "status": "ok",
                "active_rule_version": snap["active_rule"]["rule_version"],
                "lock_rev": snap["lock_rev"],
                "journal_mode": snap["journal_mode"],
            }

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {
                "routes": [
                    {"method": m, "path": p, "description": desc}
                    for m, p, desc in ROUTE_TABLE
                ]
            }

        if verb == "GET" and path == "/api/v1/tidal/state":
            return HTTPStatus.OK, self._coordinator.get_state()

        if verb == "GET" and path == "/api/v1/tidal/alerts":
            status = (query.get("status", [None])[0] or None)
            rule_version = query.get("rule_version", [None])[0] or None
            try:
                limit = int(query.get("limit", ["100"])[0])
            except (TypeError, ValueError):
                limit = 100
            alerts = self._coordinator.list_alerts(status=status, rule_version=rule_version, limit=limit)
            open_alerts = self._coordinator.list_alerts(status="OPEN", limit=1000)
            return HTTPStatus.OK, {"alerts": alerts, "open_count": len(open_alerts)}

        if verb == "GET" and path == "/api/v1/tidal/reconciliations":
            try:
                limit = int(query.get("limit", ["20"])[0])
            except (TypeError, ValueError):
                limit = 20
            return HTTPStatus.OK, {"runs": self._coordinator.list_reconciliations(limit=limit)}

        if verb == "POST" and path in {
            "/api/v1/tidal/rules",
            "/api/v1/tidal/ingest",
            "/api/v1/tidal/retract",
            "/api/v1/tidal/rollback",
            "/api/v1/tidal/reconcile",
            "/api/v1/tidal/repair",
            "/api/v1/tidal/repair-replay",
            "/api/v1/tidal/reconcile-repair",
            "/api/v1/tidal/backfill",
        }:
            try:
                payload = json.loads(body.decode("utf-8") if body else "{}")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "invalid_json", "detail": str(exc)}
            if not isinstance(payload, dict):
                return HTTPStatus.BAD_REQUEST, {"error": "invalid_payload", "detail": "JSON object required"}

            try:
                if path == "/api/v1/tidal/rules":
                    return HTTPStatus.OK, self._handle_publish_rule(payload)
                if path == "/api/v1/tidal/ingest":
                    return HTTPStatus.OK, self._handle_ingest(payload)
                if path == "/api/v1/tidal/retract":
                    return HTTPStatus.OK, self._handle_retract(payload)
                if path in {"/api/v1/tidal/reconcile", "/api/v1/tidal/repair",
                            "/api/v1/tidal/repair-replay", "/api/v1/tidal/reconcile-repair"}:
                    return HTTPStatus.OK, self._handle_reconcile(payload)
                if path == "/api/v1/tidal/backfill":
                    return HTTPStatus.OK, self._handle_backfill(payload)
                return HTTPStatus.OK, self._handle_rollback(payload)
            except (OptimisticLockConflict, IdempotencyMismatchError) as exc:
                return HTTPStatus.CONFLICT, {"error": "conflict", "detail": str(exc)}
            except StaleVersionRejectedError as exc:
                return HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "stale_version", "detail": str(exc)}
            except RepairLimitExceeded as exc:
                return HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "repair_limit_exceeded", "detail": str(exc)}
            except LedgerNotFoundError as exc:
                return HTTPStatus.NOT_FOUND, {"error": "not_found", "detail": str(exc)}
            except (FeedValidationError, KeyError, TypeError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)}

        return HTTPStatus.NOT_FOUND, {"error": "not_found", "method": verb, "path": path}

    def _handle_publish_rule(self, payload: dict[str, Any]) -> dict[str, Any]:
        rule_version = str(payload["rule_version"]).strip()
        if not rule_version:
            raise ValueError("rule_version must be non-empty")
        return self._coordinator.publish_rule(
            rule_version=rule_version,
            ebb_head_scale=float(payload.get("ebb_head_scale", 1.0)),
            flood_head_scale=float(payload.get("flood_head_scale", 0.94)),
            min_active_head_m=float(payload.get("min_active_head_m", 1.15)),
            min_gate_opening_pct=float(payload.get("min_gate_opening_pct", 8.0)),
            cavitation_limit=float(payload.get("cavitation_limit", 0.72)),
            expected_lock_rev=payload.get("expected_lock_rev"),
        )

    def _handle_ingest(self, payload: dict[str, Any]) -> dict[str, Any]:
        records = payload.get("records")
        if not isinstance(records, list):
            raise ValueError("records must be a list")
        shard_id = str(payload["shard_id"]).strip()
        idempotency_key = str(payload["idempotency_key"]).strip()
        if not shard_id or not idempotency_key:
            raise ValueError("shard_id and idempotency_key must be non-empty")
        cutoff = payload.get("cutoff_ts_ms")
        return self._coordinator.ingest_and_step(
            records,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
            expected_lock_rev=payload.get("expected_lock_rev"),
            cutoff_ts_ms=int(cutoff) if cutoff is not None else None,
            auto_rollback_on_drift=bool(payload.get("auto_rollback_on_drift", False)),
            fallback_rule_version=payload.get("fallback_rule_version"),
        )

    def _handle_retract(self, payload: dict[str, Any]) -> dict[str, Any]:
        shard_id = str(payload["shard_id"]).strip()
        return self._coordinator.retract_shard(
            shard_id,
            expected_lock_rev=payload.get("expected_lock_rev"),
            reason=str(payload.get("reason", "late_retraction")),
        )

    def _handle_rollback(self, payload: dict[str, Any]) -> dict[str, Any]:
        target_version = str(payload["target_rule_version"]).strip()
        return self._coordinator.rollback_version(
            target_version,
            expected_lock_rev=payload.get("expected_lock_rev"),
            reason=str(payload.get("reason", "api_rollback")),
        )

    def _handle_reconcile(self, payload: dict[str, Any]) -> dict[str, Any]:
        records = payload.get("records")
        if records is not None and not isinstance(records, list):
            raise ValueError("records must be a list when provided")
        cutoff = payload.get("cutoff_ts_ms")
        return self._coordinator.reconcile(
            records,
            trigger_type=str(payload.get("trigger_type", "manual_reconcile")),
            trigger_shard_id=payload.get("trigger_shard_id"),
            trigger_ref=payload.get("trigger_ref"),
            scope=str(payload.get("scope", "auto")),
            granularity=payload.get("granularity"),
            deadline_ms=payload.get("deadline_ms"),
            max_peak_kib=payload.get("max_peak_kib"),
            segment_gap_ms=payload.get("segment_gap_ms"),
            idempotency_key=payload.get("idempotency_key"),
            expected_lock_rev=payload.get("expected_lock_rev"),
            cutoff_ts_ms=int(cutoff) if cutoff is not None else None,
            reason=str(payload.get("reason", "api_reconcile")),
            enforce_limits=bool(payload.get("enforce_limits", False)),
        )

    def _handle_backfill(self, payload: dict[str, Any]) -> dict[str, Any]:
        records = payload.get("records")
        if not isinstance(records, list):
            raise ValueError("records must be a list")
        shard_id = str(payload["shard_id"]).strip()
        idempotency_key = str(payload["idempotency_key"]).strip()
        if not shard_id or not idempotency_key:
            raise ValueError("shard_id and idempotency_key must be non-empty")
        cutoff = payload.get("cutoff_ts_ms")
        source_version = payload.get("source_rule_version") or payload.get("rule_version")
        return self._coordinator.backfill_records(
            records,
            shard_id=shard_id,
            idempotency_key=idempotency_key,
            source_rule_version=str(source_version) if source_version else None,
            expected_lock_rev=payload.get("expected_lock_rev"),
            cutoff_ts_ms=int(cutoff) if cutoff is not None else None,
            reason=str(payload.get("reason", "api_backfill")),
        )


def create_http_server(
    host: str,
    port: int,
    coordinator: TidalStationCoordinator,
) -> ThreadingHTTPServer:
    """Construct a ThreadingHTTPServer wired to TidalRouter."""
    router = TidalRouter(coordinator)

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _write_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status_code, payload = router.dispatch("GET", self.path)
            self._write_json(status_code, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            status_code, payload = router.dispatch("POST", self.path, body)
            self._write_json(status_code, payload)

    return ThreadingHTTPServer((host, port), _Handler)
