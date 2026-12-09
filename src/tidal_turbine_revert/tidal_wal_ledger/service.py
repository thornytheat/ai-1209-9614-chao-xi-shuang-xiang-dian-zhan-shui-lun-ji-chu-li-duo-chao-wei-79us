from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Iterator, Mapping, Sequence

from tidal_turbine_revert.ebb_flood_stepper.contracts import BidirectionalModelState
from tidal_turbine_revert.ebb_flood_stepper.service import init_model_state
from tidal_turbine_revert.runner_power_sum.contracts import RunnerAccumulator, RunnerPowerSummary
from tidal_turbine_revert.runner_power_sum.service import (
    accumulator_to_summary,
    empty_accumulator,
    merge_accumulators,
)
from tidal_turbine_revert.slack_tide_mask.contracts import TideTableRule

from .contracts import (
    IdempotencyMismatchError,
    LedgerNotFoundError,
    LedgerSnapshot,
    OptimisticLockConflict,
    ShardCommitOutcome,
    ShardRetractOutcome,
    StaleVersionRejectedError,
    VersionRollbackOutcome,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ledger_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_rule_version TEXT NOT NULL,
    lock_rev INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tide_rule_versions (
    rule_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_version TEXT NOT NULL UNIQUE,
    ebb_head_scale REAL NOT NULL,
    flood_head_scale REAL NOT NULL,
    min_active_head_m REAL NOT NULL,
    min_gate_opening_pct REAL NOT NULL,
    cavitation_limit REAL NOT NULL,
    variance_floor REAL NOT NULL,
    parent_version TEXT,
    is_fenced INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS shard_commits (
    commit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    idempotency_key TEXT NOT NULL UNIQUE,
    shard_id TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    tidal_phase TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    accumulator_json TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS efficiency_checkpoints (
    ckpt_id INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_version TEXT NOT NULL,
    lock_rev INTEGER NOT NULL,
    epoch_seq INTEGER NOT NULL,
    state_json TEXT NOT NULL,
    is_quarantined INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    lock_rev INTEGER NOT NULL,
    detail_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS shard_phase_reductions (
    commit_id INTEGER NOT NULL,
    phase TEXT NOT NULL,
    accumulator_json TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (commit_id, phase)
);
CREATE TABLE IF NOT EXISTS alert_records (
    alert_key TEXT PRIMARY KEY,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'warning',
    rule_version TEXT NOT NULL,
    status TEXT NOT NULL,
    phase TEXT,
    shard_ids_json TEXT NOT NULL DEFAULT '[]',
    unit_ids_json TEXT NOT NULL DEFAULT '[]',
    title TEXT NOT NULL DEFAULT '',
    conclusion TEXT NOT NULL DEFAULT '',
    metrics_json TEXT NOT NULL DEFAULT '{}',
    first_seen_rev INTEGER NOT NULL DEFAULT 0,
    last_seen_rev INTEGER NOT NULL DEFAULT 0,
    resolved_rev INTEGER,
    reconciliation_id TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS reconciliation_runs (
    run_id TEXT PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    trigger_type TEXT NOT NULL,
    trigger_ref TEXT NOT NULL DEFAULT '',
    rule_version TEXT NOT NULL,
    scope_json TEXT NOT NULL DEFAULT '{}',
    plan_json TEXT NOT NULL DEFAULT '{}',
    report_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'completed',
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS generation_snapshots (
    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_version TEXT NOT NULL,
    lock_rev INTEGER NOT NULL,
    reconciliation_id TEXT,
    granularity TEXT NOT NULL DEFAULT 'station',
    summary_json TEXT NOT NULL,
    phase_summaries_json TEXT NOT NULL DEFAULT '[]',
    output_totals_json TEXT NOT NULL DEFAULT '{}',
    record_count INTEGER NOT NULL DEFAULT 0,
    shard_count INTEGER NOT NULL DEFAULT 0,
    digest TEXT NOT NULL DEFAULT '',
    created_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alert_records_status ON alert_records(status, rule_version);
CREATE INDEX IF NOT EXISTS idx_generation_snapshots_version ON generation_snapshots(rule_version, snapshot_id);
CREATE INDEX IF NOT EXISTS idx_phase_reductions_phase ON shard_phase_reductions(phase);
"""


def _now_ms() -> int:
    return int(time.time() * 1000)


def _digest_payload(shard_id: str, acc: RunnerAccumulator) -> str:
    raw = json.dumps({"shard_id": shard_id, "accumulator": acc.to_dict()}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class TidalWalLedger:
    """SQLite WAL ledger for calibration rules, shard commits, checkpoints, and rollback isolation."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_target = str(db_path)
        self._lock = threading.RLock()
        if self._db_target != ":memory:":
            Path(self._db_target).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_target, timeout=10.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            mode_row = self._conn.execute("PRAGMA journal_mode=WAL;").fetchone()
            self._journal_mode = str(mode_row[0]) if mode_row else "unknown"
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _immediate_tx(self) -> Iterator[None]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                yield
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def _insert_rule(self, rule: TideTableRule, parent_version: str | None, now_ms: int) -> None:
        self._conn.execute(
            "INSERT INTO tide_rule_versions (rule_version, ebb_head_scale, flood_head_scale, "
            "min_active_head_m, min_gate_opening_pct, cavitation_limit, variance_floor, "
            "parent_version, is_fenced, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?);",
            (
                rule.rule_version, rule.ebb_head_scale, rule.flood_head_scale,
                rule.min_active_head_m, rule.min_gate_opening_pct, rule.cavitation_limit,
                rule.variance_floor, parent_version, now_ms,
            ),
        )

    def _insert_checkpoint(self, state: BidirectionalModelState, now_ms: int) -> None:
        self._conn.execute(
            "INSERT INTO efficiency_checkpoints (rule_version, lock_rev, epoch_seq, state_json, is_quarantined, created_at_ms) "
            "VALUES (?, ?, ?, ?, 0, ?);",
            (state.rule_version, state.lock_rev, state.epoch_seq, json.dumps(state.to_dict(), sort_keys=True), now_ms),
        )

    def _insert_audit(self, event_type: str, rule_version: str, lock_rev: int, detail: dict[str, Any], now_ms: int) -> None:
        self._conn.execute(
            "INSERT INTO audit_events (event_type, rule_version, lock_rev, detail_json, created_at_ms) VALUES (?, ?, ?, ?, ?);",
            (event_type, rule_version, lock_rev, json.dumps(detail, sort_keys=True), now_ms),
        )

    def _load_rule_row(self, rule_version: str, lock_rev: int, is_active: bool) -> TideTableRule:
        row = self._conn.execute("SELECT * FROM tide_rule_versions WHERE rule_version = ?;", (rule_version,)).fetchone()
        if row is None:
            raise LedgerNotFoundError(f"rule_version not found: {rule_version}")
        return TideTableRule(
            rule_version=str(row["rule_version"]), lock_rev=lock_rev,
            ebb_head_scale=float(row["ebb_head_scale"]), flood_head_scale=float(row["flood_head_scale"]),
            min_active_head_m=float(row["min_active_head_m"]), min_gate_opening_pct=float(row["min_gate_opening_pct"]),
            cavitation_limit=float(row["cavitation_limit"]), variance_floor=float(row["variance_floor"]),
            is_active=is_active and not bool(row["is_fenced"]),
        )

    def _load_latest_clean_state(self, rule_version: str, lock_rev: int) -> BidirectionalModelState:
        row = self._conn.execute(
            "SELECT state_json FROM efficiency_checkpoints WHERE rule_version = ? AND is_quarantined = 0 "
            "ORDER BY ckpt_id DESC LIMIT 1;",
            (rule_version,),
        ).fetchone()
        if row is None:
            return init_model_state(rule_version, lock_rev=lock_rev)
        loaded = BidirectionalModelState.from_dict(json.loads(str(row["state_json"])))
        return BidirectionalModelState(
            rule_version=loaded.rule_version, lock_rev=lock_rev,
            epoch_seq=loaded.epoch_seq, ebb=loaded.ebb, flood=loaded.flood,
        )

    def _check_expected_lock(self, expected_lock_rev: int) -> tuple[str, int]:
        meta = self._conn.execute("SELECT active_rule_version, lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
        if meta is None:
            raise LedgerNotFoundError("ledger_meta is not initialized")
        current_rev = int(meta["lock_rev"])
        if current_rev != expected_lock_rev:
            raise OptimisticLockConflict(f"optimistic lock conflict: expected={expected_lock_rev}, actual={current_rev}")
        return str(meta["active_rule_version"]), current_rev

    def bootstrap_default_rule(self, rule: TideTableRule) -> LedgerSnapshot:
        """Seed initial rule version and baseline model checkpoint if the ledger is empty."""
        with self._immediate_tx():
            if self._conn.execute("SELECT 1 FROM ledger_meta WHERE id = 1;").fetchone() is None:
                now = _now_ms()
                self._insert_rule(rule, None, now)
                self._conn.execute(
                    "INSERT INTO ledger_meta (id, active_rule_version, lock_rev, updated_at_ms) VALUES (1, ?, ?, ?);",
                    (rule.rule_version, rule.lock_rev, now),
                )
                self._insert_checkpoint(init_model_state(rule.rule_version, lock_rev=rule.lock_rev), now)
                self._insert_audit("BOOTSTRAP", rule.rule_version, rule.lock_rev, {"rule": rule.to_dict()}, now)
        return self.get_active_snapshot()

    def get_active_snapshot(self) -> LedgerSnapshot:
        """Read current active tide-table rule, revision lock, clean checkpoint, and fences."""
        with self._lock:
            meta = self._conn.execute("SELECT active_rule_version, lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
            if meta is None:
                raise LedgerNotFoundError("ledger_meta is not initialized")
            active_ver, lock_rev = str(meta["active_rule_version"]), int(meta["lock_rev"])
            fenced = self._conn.execute("SELECT rule_version FROM tide_rule_versions WHERE is_fenced = 1 ORDER BY rule_seq;").fetchall()
            quarantined = self._conn.execute("SELECT DISTINCT shard_id FROM shard_commits WHERE status = 'QUARANTINED' ORDER BY shard_id;").fetchall()
            cnt_row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM shard_commits WHERE rule_version = ? AND status = 'COMMITTED';",
                (active_ver,),
            ).fetchone()
            alert_row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM alert_records WHERE rule_version = ? AND status = 'OPEN';",
                (active_ver,),
            ).fetchone()
            return LedgerSnapshot(
                active_rule=self._load_rule_row(active_ver, lock_rev, is_active=True),
                lock_rev=lock_rev,
                model_state=self._load_latest_clean_state(active_ver, lock_rev),
                fenced_versions=tuple(str(r["rule_version"]) for r in fenced),
                quarantined_shards=tuple(str(r["shard_id"]) for r in quarantined),
                committed_shard_count=int(cnt_row["cnt"]) if cnt_row else 0,
                journal_mode=self._journal_mode,
                generation_snapshot=self.get_latest_generation_snapshot(active_ver),
                open_alert_count=int(alert_row["cnt"]) if alert_row else 0,
            )

    def publish_rule_version(
        self, rule: TideTableRule, expected_lock_rev: int, *, parent_version: str | None = None,
    ) -> LedgerSnapshot:
        """Publish a new tide-table rule version under BEGIN IMMEDIATE optimistic lock."""
        with self._immediate_tx():
            active_ver, current_rev = self._check_expected_lock(expected_lock_rev)
            if self._conn.execute("SELECT 1 FROM tide_rule_versions WHERE rule_version = ?;", (rule.rule_version,)).fetchone():
                raise ValueError(f"rule_version already exists: {rule.rule_version}")
            new_rev, now = current_rev + 1, _now_ms()
            self._insert_rule(rule, parent_version or active_ver, now)
            self._conn.execute(
                "UPDATE ledger_meta SET active_rule_version = ?, lock_rev = ?, updated_at_ms = ? WHERE id = 1;",
                (rule.rule_version, new_rev, now),
            )
            self._insert_checkpoint(init_model_state(rule.rule_version, lock_rev=new_rev), now)
            self._insert_audit("PUBLISH_RULE", rule.rule_version, new_rev, {"previous_version": active_ver}, now)
        return self.get_active_snapshot()

    def _upsert_alert_row(self, conn: sqlite3.Connection, alert: Mapping[str, Any], now_ms: int) -> None:
        """Insert or refresh a deterministic alert ledger row (no duplicate conclusions on rerun)."""
        key = str(alert["alert_key"])
        existing = conn.execute("SELECT created_at_ms FROM alert_records WHERE alert_key = ?;", (key,)).fetchone()
        created_at = int(alert.get("created_at_ms") or (int(existing["created_at_ms"]) if existing else now_ms))
        updated_at = int(alert.get("updated_at_ms") or now_ms)
        conn.execute(
            "INSERT INTO alert_records (alert_key, alert_type, severity, rule_version, status, phase, "
            "shard_ids_json, unit_ids_json, title, conclusion, metrics_json, first_seen_rev, last_seen_rev, "
            "resolved_rev, reconciliation_id, created_at_ms, updated_at_ms) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(alert_key) DO UPDATE SET alert_type = excluded.alert_type, severity = excluded.severity, "
            "rule_version = excluded.rule_version, status = excluded.status, phase = excluded.phase, "
            "shard_ids_json = excluded.shard_ids_json, unit_ids_json = excluded.unit_ids_json, "
            "title = excluded.title, conclusion = excluded.conclusion, metrics_json = excluded.metrics_json, "
            "first_seen_rev = alert_records.first_seen_rev, last_seen_rev = excluded.last_seen_rev, "
            "resolved_rev = NULL, reconciliation_id = excluded.reconciliation_id, updated_at_ms = excluded.updated_at_ms;",
            (
                key, str(alert.get("alert_type", "unknown")), str(alert.get("severity", "warning")),
                str(alert["rule_version"]), str(alert.get("status", "OPEN")), alert.get("phase"),
                json.dumps(list(alert.get("shard_ids", ())), sort_keys=True),
                json.dumps(list(alert.get("unit_ids", ())), sort_keys=True),
                str(alert.get("title", "")), str(alert.get("conclusion", "")),
                json.dumps(dict(alert.get("metrics", {})), sort_keys=True, default=str),
                int(alert.get("first_seen_rev", 0)), int(alert.get("last_seen_rev", 0)),
                alert.get("resolved_rev"), alert.get("reconciliation_id"), created_at, updated_at,
            ),
        )

    def _insert_phase_reductions(
        self,
        conn: sqlite3.Connection,
        commit_id: int,
        phase_reductions: Sequence[Mapping[str, Any]] | None,
    ) -> None:
        """Persist directional per-phase reductions so retraction/repair can replay weights exactly."""
        if not phase_reductions:
            return
        for item in phase_reductions:
            acc = item["accumulator"]
            summary = item["summary"]
            meta = dict(item.get("meta", {}) or {})
            conn.execute(
                "INSERT OR REPLACE INTO shard_phase_reductions "
                "(commit_id, phase, accumulator_json, summary_json, meta_json) VALUES (?, ?, ?, ?, ?);",
                (
                    commit_id, str(item["phase"]),
                    json.dumps(acc.to_dict(), sort_keys=True),
                    json.dumps(summary.to_dict(), sort_keys=True),
                    json.dumps(meta, sort_keys=True, default=str),
                ),
            )

    def commit_shard_and_checkpoint(
        self,
        shard_id: str,
        idempotency_key: str,
        accumulator: RunnerAccumulator,
        summary: RunnerPowerSummary,
        next_state: BidirectionalModelState,
        expected_lock_rev: int,
        *,
        phase_reductions: Sequence[Mapping[str, Any]] | None = None,
        alerts: Sequence[Mapping[str, Any]] | None = None,
    ) -> ShardCommitOutcome:
        """Persist a shard reduction and efficiency checkpoint idempotently under optimistic lock."""
        digest = _digest_payload(shard_id, accumulator)
        with self._immediate_tx():
            dup = self._conn.execute("SELECT * FROM shard_commits WHERE idempotency_key = ?;", (idempotency_key,)).fetchone()
            if dup is not None:
                if str(dup["payload_digest"]) != digest:
                    raise IdempotencyMismatchError(f"idempotency_key {idempotency_key!r} reused with mismatched payload")
                meta = self._conn.execute("SELECT lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
                cur_rev = int(meta["lock_rev"]) if meta else expected_lock_rev
                return ShardCommitOutcome(
                    commit_id=int(dup["commit_id"]), shard_id=str(dup["shard_id"]),
                    rule_version=str(dup["rule_version"]), lock_rev=cur_rev, deduplicated=True,
                    payload_digest=digest, summary=RunnerPowerSummary.from_dict(json.loads(str(dup["summary_json"]))),
                    model_state=self._load_latest_clean_state(str(dup["rule_version"]), cur_rev),
                )

            active_ver, current_rev = self._check_expected_lock(expected_lock_rev)
            if accumulator.rule_version != active_ver or next_state.rule_version != active_ver:
                raise StaleVersionRejectedError(f"version mismatch: active={active_ver}, acc={accumulator.rule_version}")
            rule_row = self._conn.execute("SELECT is_fenced FROM tide_rule_versions WHERE rule_version = ?;", (accumulator.rule_version,)).fetchone()
            if rule_row is None or int(rule_row["is_fenced"]) == 1:
                raise StaleVersionRejectedError(f"rule_version is fenced: {accumulator.rule_version}")

            new_rev, now = current_rev + 1, _now_ms()
            cur = self._conn.execute(
                "INSERT INTO shard_commits (idempotency_key, shard_id, rule_version, tidal_phase, status, "
                "payload_digest, accumulator_json, summary_json, created_at_ms) VALUES (?, ?, ?, ?, 'COMMITTED', ?, ?, ?, ?);",
                (
                    idempotency_key, shard_id, accumulator.rule_version, accumulator.tidal_phase,
                    digest, json.dumps(accumulator.to_dict(), sort_keys=True), json.dumps(summary.to_dict(), sort_keys=True), now,
                ),
            )
            commit_id = int(cur.lastrowid or 0)
            self._insert_phase_reductions(self._conn, commit_id, phase_reductions)
            for alert in alerts or ():
                self._upsert_alert_row(self._conn, alert, now)
            committed_state = BidirectionalModelState(
                rule_version=next_state.rule_version, lock_rev=new_rev,
                epoch_seq=next_state.epoch_seq, ebb=next_state.ebb, flood=next_state.flood,
            )
            self._insert_checkpoint(committed_state, now)
            self._conn.execute("UPDATE ledger_meta SET lock_rev = ?, updated_at_ms = ? WHERE id = 1;", (new_rev, now))
            self._insert_audit("SHARD_COMMIT", active_ver, new_rev, {"shard_id": shard_id, "idempotency_key": idempotency_key}, now)
            return ShardCommitOutcome(
                commit_id=commit_id, shard_id=shard_id, rule_version=active_ver,
                lock_rev=new_rev, deduplicated=False, payload_digest=digest, summary=summary, model_state=committed_state,
            )

    def retract_shard(self, shard_id: str, expected_lock_rev: int, *, reason: str = "late_retraction") -> ShardRetractOutcome:
        """Retract a committed shard and recompute active aggregate state from remaining shards."""
        with self._immediate_tx():
            active_ver, current_rev = self._check_expected_lock(expected_lock_rev)
            target = self._conn.execute(
                "SELECT commit_id FROM shard_commits WHERE shard_id = ? AND rule_version = ? AND status = 'COMMITTED' "
                "ORDER BY commit_id DESC LIMIT 1;",
                (shard_id, active_ver),
            ).fetchone()
            if target is None:
                raise LedgerNotFoundError(f"no committed shard {shard_id!r} for active rule {active_ver}")

            self._conn.execute("UPDATE shard_commits SET status = 'RETRACTED' WHERE commit_id = ?;", (int(target["commit_id"]),))
            rows = self._conn.execute(
                "SELECT accumulator_json FROM shard_commits WHERE rule_version = ? AND status = 'COMMITTED' ORDER BY commit_id ASC;",
                (active_ver,),
            ).fetchall()
            if not rows:
                recomputed = empty_accumulator(active_ver, "all")
            else:
                recomputed = RunnerAccumulator.from_dict(json.loads(str(rows[0]["accumulator_json"])))
                for row in rows[1:]:
                    recomputed = merge_accumulators(recomputed, RunnerAccumulator.from_dict(json.loads(str(row["accumulator_json"]))))

            new_rev, now = current_rev + 1, _now_ms()
            self._conn.execute("UPDATE ledger_meta SET lock_rev = ?, updated_at_ms = ? WHERE id = 1;", (new_rev, now))
            self._insert_audit("SHARD_RETRACT", active_ver, new_rev, {"shard_id": shard_id, "reason": reason, "remaining": len(rows)}, now)
            return ShardRetractOutcome(
                retracted_shard_id=shard_id, rule_version=active_ver, lock_rev=new_rev,
                remaining_shard_count=len(rows), recomputed_accumulator=recomputed,
                recomputed_summary=accumulator_to_summary(recomputed),
            )

    def rollback_to_version(
        self, target_rule_version: str, expected_lock_rev: int, *, reason: str = "cavitation_drift_rollback",
    ) -> VersionRollbackOutcome:
        """Roll back active tide-table rule and quarantine checkpoints/shards from superseded versions."""
        with self._immediate_tx():
            prev_ver, current_rev = self._check_expected_lock(expected_lock_rev)
            target_row = self._conn.execute("SELECT rule_seq FROM tide_rule_versions WHERE rule_version = ?;", (target_rule_version,)).fetchone()
            if target_row is None:
                raise LedgerNotFoundError(f"target rule_version not found: {target_rule_version}")
            superseded_rows = self._conn.execute(
                "SELECT rule_version FROM tide_rule_versions WHERE rule_seq > ? ORDER BY rule_seq;",
                (int(target_row["rule_seq"]),),
            ).fetchall()
            superseded = [str(r["rule_version"]) for r in superseded_rows]
            if prev_ver != target_rule_version and prev_ver not in superseded:
                superseded.append(prev_ver)

            quarantined_shards: list[str] = []
            quarantined_ckpts = 0
            if superseded:
                marks = ",".join("?" for _ in superseded)
                self._conn.execute(f"UPDATE tide_rule_versions SET is_fenced = 1 WHERE rule_version IN ({marks});", superseded)
                ckpt_cur = self._conn.execute(
                    f"UPDATE efficiency_checkpoints SET is_quarantined = 1 WHERE rule_version IN ({marks}) AND is_quarantined = 0;",
                    superseded,
                )
                quarantined_ckpts = int(ckpt_cur.rowcount or 0)
                shard_rows = self._conn.execute(
                    f"SELECT DISTINCT shard_id FROM shard_commits WHERE rule_version IN ({marks}) AND status = 'COMMITTED';",
                    superseded,
                ).fetchall()
                quarantined_shards = [str(r["shard_id"]) for r in shard_rows]
                self._conn.execute(
                    f"UPDATE shard_commits SET status = 'QUARANTINED' WHERE rule_version IN ({marks}) AND status = 'COMMITTED';",
                    superseded,
                )

            self._conn.execute("UPDATE tide_rule_versions SET is_fenced = 0 WHERE rule_version = ?;", (target_rule_version,))
            new_rev, now = current_rev + 1, _now_ms()
            self._conn.execute(
                "UPDATE ledger_meta SET active_rule_version = ?, lock_rev = ?, updated_at_ms = ? WHERE id = 1;",
                (target_rule_version, new_rev, now),
            )
            restored_rule = self._load_rule_row(target_rule_version, new_rev, is_active=True)
            restored_state = self._load_latest_clean_state(target_rule_version, new_rev)
            self._insert_audit(
                "VERSION_ROLLBACK", target_rule_version, new_rev,
                {"previous_version": prev_ver, "fenced_versions": superseded, "reason": reason}, now,
            )
            return VersionRollbackOutcome(
                previous_version=prev_ver, restored_rule=restored_rule, restored_state=restored_state,
                lock_rev=new_rev, fenced_versions=tuple(sorted(superseded)),
                quarantined_shards=tuple(sorted(quarantined_shards)), quarantined_checkpoints=quarantined_ckpts,
            )

    def list_audit_events(self, limit: int = 50) -> list[dict[str, Any]]:
        """Retrieve recent WAL ledger audit trail events."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT event_id, event_type, rule_version, lock_rev, detail_json, created_at_ms "
                "FROM audit_events ORDER BY event_id DESC LIMIT ?;",
                (limit,),
            ).fetchall()
            return [
                {
                    "event_id": int(r["event_id"]),
                    "event_type": str(r["event_type"]),
                    "rule_version": str(r["rule_version"]),
                    "lock_rev": int(r["lock_rev"]),
                    "detail": json.loads(str(r["detail_json"])),
                    "created_at_ms": int(r["created_at_ms"]),
                }
                for r in rows
            ]

    def record_audit_event(self, event_type: str, rule_version: str, lock_rev: int, detail: dict[str, Any]) -> None:
        """Append an explicit audit event (used by cross-version blocking and repair evidence)."""
        with self._immediate_tx():
            self._insert_audit(event_type, rule_version, lock_rev, detail, _now_ms())

    def get_rule_version(self, rule_version: str) -> TideTableRule | None:
        """Load a stored calibration rule by version regardless of active status."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tide_rule_versions WHERE rule_version = ?;", (rule_version,),
            ).fetchone()
            if row is None:
                return None
            meta = self._conn.execute("SELECT lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
            return TideTableRule(
                rule_version=str(row["rule_version"]),
                lock_rev=int(meta["lock_rev"]) if meta else 0,
                ebb_head_scale=float(row["ebb_head_scale"]),
                flood_head_scale=float(row["flood_head_scale"]),
                min_active_head_m=float(row["min_active_head_m"]),
                min_gate_opening_pct=float(row["min_gate_opening_pct"]),
                cavitation_limit=float(row["cavitation_limit"]),
                variance_floor=float(row["variance_floor"]),
                is_active=not bool(row["is_fenced"]),
            )

    def get_clean_model_state(self, rule_version: str) -> BidirectionalModelState:
        """Load the newest non-quarantined efficiency checkpoint for an arbitrary rule version."""
        with self._lock:
            meta = self._conn.execute("SELECT lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
            rev = int(meta["lock_rev"]) if meta else 1
            return self._load_latest_clean_state(rule_version, rev)

    def insert_alert(self, alert: Mapping[str, Any]) -> dict[str, Any]:
        """Persist a single alert ledger entry (idempotent by deterministic alert_key) with audit trail."""
        with self._immediate_tx():
            now = _now_ms()
            self._upsert_alert_row(self._conn, alert, now)
            self._insert_audit(
                "ALERT_RAISED", str(alert["rule_version"]), int(alert.get("last_seen_rev", 0) or 0),
                {"alert_key": alert["alert_key"], "alert_type": alert.get("alert_type"),
                 "status": alert.get("status", "OPEN")}, now,
            )
        return self.get_alert(str(alert["alert_key"])) or {}

    def get_alert(self, alert_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM alert_records WHERE alert_key = ?;", (alert_key,)).fetchone()
            return self._alert_row_to_dict(row) if row is not None else None

    def list_alerts(
        self, *, status: str | None = None, rule_version: str | None = None, limit: int = 100,
    ) -> list[dict[str, Any]]:
        """List alert ledger entries newest-updated first, optionally filtered by status/version."""
        sql = "SELECT * FROM alert_records WHERE 1 = 1"
        params: list[Any] = []
        if status:
            sql += " AND status = ?"
            params.append(status.upper())
        if rule_version:
            sql += " AND rule_version = ?"
            params.append(rule_version)
        sql += " ORDER BY updated_at_ms DESC, alert_key ASC LIMIT ?;"
        params.append(max(1, min(int(limit), 10000)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._alert_row_to_dict(r) for r in rows]

    @staticmethod
    def _alert_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "alert_key": str(row["alert_key"]),
            "alert_type": str(row["alert_type"]),
            "severity": str(row["severity"]),
            "rule_version": str(row["rule_version"]),
            "status": str(row["status"]),
            "phase": row["phase"],
            "shard_ids": json.loads(str(row["shard_ids_json"])),
            "unit_ids": json.loads(str(row["unit_ids_json"])),
            "title": str(row["title"]),
            "conclusion": str(row["conclusion"]),
            "metrics": json.loads(str(row["metrics_json"])),
            "first_seen_rev": int(row["first_seen_rev"]),
            "last_seen_rev": int(row["last_seen_rev"]),
            "resolved_rev": None if row["resolved_rev"] is None else int(row["resolved_rev"]),
            "reconciliation_id": row["reconciliation_id"],
            "created_at_ms": int(row["created_at_ms"]),
            "updated_at_ms": int(row["updated_at_ms"]),
        }

    def list_shard_commit_scope(self, rule_version: str) -> list[dict[str, Any]]:
        """Return every shard commit row (including retracted/quarantined) with parsed accumulators."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT commit_id, idempotency_key, shard_id, rule_version, tidal_phase, status, "
                "payload_digest, accumulator_json, summary_json, created_at_ms "
                "FROM shard_commits WHERE rule_version = ? ORDER BY commit_id ASC;",
                (rule_version,),
            ).fetchall()
            return [
                {
                    "commit_id": int(r["commit_id"]),
                    "idempotency_key": str(r["idempotency_key"]),
                    "shard_id": str(r["shard_id"]),
                    "rule_version": str(r["rule_version"]),
                    "tidal_phase": str(r["tidal_phase"]),
                    "status": str(r["status"]),
                    "payload_digest": str(r["payload_digest"]),
                    "accumulator": RunnerAccumulator.from_dict(json.loads(str(r["accumulator_json"]))),
                    "summary": RunnerPowerSummary.from_dict(json.loads(str(r["summary_json"]))),
                    "created_at_ms": int(r["created_at_ms"]),
                }
                for r in rows
            ]

    def list_phase_reductions(
        self, rule_version: str, *, status: str | None = "COMMITTED",
    ) -> list[dict[str, Any]]:
        """Return directional per-phase reductions in canonical commit/phase replay order."""
        sql = (
            "SELECT pr.commit_id AS commit_id, pr.phase AS phase, pr.accumulator_json AS acc_json, "
            "pr.summary_json AS sum_json, pr.meta_json AS meta_json, sc.shard_id AS commit_shard_id, "
            "sc.status AS commit_status FROM shard_phase_reductions pr "
            "JOIN shard_commits sc ON sc.commit_id = pr.commit_id WHERE sc.rule_version = ?"
        )
        params: list[Any] = [rule_version]
        if status:
            sql += " AND sc.status = ?"
            params.append(status)
        sql += (
            " ORDER BY sc.commit_id ASC, CASE pr.phase WHEN 'ebb' THEN 0 WHEN 'flood' THEN 1 ELSE 2 END, "
            "pr.phase ASC;"
        )
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [
                {
                    "commit_id": int(r["commit_id"]),
                    "commit_shard_id": str(r["commit_shard_id"]),
                    "phase": str(r["phase"]),
                    "accumulator": RunnerAccumulator.from_dict(json.loads(str(r["acc_json"]))),
                    "summary": RunnerPowerSummary.from_dict(json.loads(str(r["sum_json"]))),
                    "meta": json.loads(str(r["meta_json"] or "{}")),
                    "commit_status": str(r["commit_status"]),
                }
                for r in rows
            ]

    def get_latest_generation_snapshot(self, rule_version: str) -> dict[str, Any] | None:
        """Load the newest persisted station generation snapshot for a rule version."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM generation_snapshots WHERE rule_version = ? ORDER BY snapshot_id DESC LIMIT 1;",
                (rule_version,),
            ).fetchone()
            return self._generation_snapshot_to_dict(row) if row is not None else None

    @staticmethod
    def _generation_snapshot_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "snapshot_id": int(row["snapshot_id"]),
            "rule_version": str(row["rule_version"]),
            "lock_rev": int(row["lock_rev"]),
            "reconciliation_id": row["reconciliation_id"],
            "granularity": str(row["granularity"]),
            "summary": RunnerPowerSummary.from_dict(json.loads(str(row["summary_json"]))).to_dict(),
            "phase_summaries": [
                RunnerPowerSummary.from_dict(item).to_dict()
                for item in json.loads(str(row["phase_summaries_json"] or "[]"))
            ],
            "output_totals": json.loads(str(row["output_totals_json"] or "{}")),
            "record_count": int(row["record_count"]),
            "shard_count": int(row["shard_count"]),
            "digest": str(row["digest"]),
            "created_at_ms": int(row["created_at_ms"]),
        }

    def get_reconciliation_run_by_key(self, idempotency_key: str) -> dict[str, Any] | None:
        """Return a previously completed reconciliation run (used for rerun idempotency)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reconciliation_runs WHERE idempotency_key = ?;", (idempotency_key,),
            ).fetchone()
            if row is None:
                return None
            return {
                "run_id": str(row["run_id"]),
                "idempotency_key": row["idempotency_key"],
                "trigger_type": str(row["trigger_type"]),
                "trigger_ref": str(row["trigger_ref"]),
                "rule_version": str(row["rule_version"]),
                "scope": json.loads(str(row["scope_json"])),
                "plan": json.loads(str(row["plan_json"])),
                "report": json.loads(str(row["report_json"])),
                "status": str(row["status"]),
                "created_at_ms": int(row["created_at_ms"]),
            }

    def list_reconciliation_run_summaries(self, limit: int = 20) -> list[dict[str, Any]]:
        """List repair evidence runs without embedding full reports."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT run_id, idempotency_key, trigger_type, trigger_ref, rule_version, scope_json, "
                "plan_json, status, created_at_ms FROM reconciliation_runs ORDER BY rowid DESC LIMIT ?;",
                (max(1, min(int(limit), 500)),),
            ).fetchall()
            return [
                {
                    "run_id": str(r["run_id"]),
                    "idempotency_key": r["idempotency_key"],
                    "trigger_type": str(r["trigger_type"]),
                    "trigger_ref": str(r["trigger_ref"]),
                    "rule_version": str(r["rule_version"]),
                    "scope_shard_ids": json.loads(str(r["scope_json"] or "{}")).get("shard_ids", []),
                    "granularity": json.loads(str(r["plan_json"] or "{}")).get("selected_granularity"),
                    "status": str(r["status"]),
                    "created_at_ms": int(r["created_at_ms"]),
                }
                for r in rows
            ]

    def commit_backfill_shard(
        self,
        *,
        shard_id: str,
        idempotency_key: str,
        accumulator: RunnerAccumulator,
        summary: RunnerPowerSummary,
        next_state: BidirectionalModelState,
        expected_lock_rev: int,
        phase_reductions: Sequence[Mapping[str, Any]] | None = None,
        alerts: Sequence[Mapping[str, Any]] | None = None,
    ) -> ShardCommitOutcome:
        """Commit backfilled data to its OWN (possibly historical, non-active) rule version.

        The active calibration pointer and its optimistic revision are intentionally untouched:
        old-version data can never be written into the current active version through this path.
        """
        digest = _digest_payload(shard_id, accumulator)
        with self._immediate_tx():
            dup = self._conn.execute("SELECT * FROM shard_commits WHERE idempotency_key = ?;", (idempotency_key,)).fetchone()
            if dup is not None:
                if str(dup["payload_digest"]) != digest:
                    raise IdempotencyMismatchError(f"idempotency_key {idempotency_key!r} reused with mismatched payload")
                meta = self._conn.execute("SELECT lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
                cur_rev = int(meta["lock_rev"]) if meta else expected_lock_rev
                return ShardCommitOutcome(
                    commit_id=int(dup["commit_id"]), shard_id=str(dup["shard_id"]),
                    rule_version=str(dup["rule_version"]), lock_rev=cur_rev, deduplicated=True,
                    payload_digest=digest, summary=RunnerPowerSummary.from_dict(json.loads(str(dup["summary_json"]))),
                    model_state=self._load_latest_clean_state(str(dup["rule_version"]), cur_rev),
                )

            active_ver, current_rev = self._check_expected_lock(expected_lock_rev)
            target_ver = accumulator.rule_version
            rule_row = self._conn.execute(
                "SELECT is_fenced FROM tide_rule_versions WHERE rule_version = ?;", (target_ver,),
            ).fetchone()
            if rule_row is None:
                raise LedgerNotFoundError(f"backfill target rule_version not found: {target_ver}")
            if int(rule_row["is_fenced"]) == 1:
                raise StaleVersionRejectedError(f"backfill target rule_version is fenced: {target_ver}")
            if next_state.rule_version != target_ver:
                raise StaleVersionRejectedError(
                    f"backfill state version mismatch: target={target_ver}, state={next_state.rule_version}"
                )

            now = _now_ms()
            cur = self._conn.execute(
                "INSERT INTO shard_commits (idempotency_key, shard_id, rule_version, tidal_phase, status, "
                "payload_digest, accumulator_json, summary_json, created_at_ms) VALUES (?, ?, ?, ?, 'COMMITTED', ?, ?, ?, ?);",
                (
                    idempotency_key, shard_id, target_ver, accumulator.tidal_phase,
                    digest, json.dumps(accumulator.to_dict(), sort_keys=True),
                    json.dumps(summary.to_dict(), sort_keys=True), now,
                ),
            )
            commit_id = int(cur.lastrowid or 0)
            self._insert_phase_reductions(self._conn, commit_id, phase_reductions)
            for alert in alerts or ():
                self._upsert_alert_row(self._conn, alert, now)
            committed_state = BidirectionalModelState(
                rule_version=target_ver, lock_rev=current_rev,
                epoch_seq=next_state.epoch_seq, ebb=next_state.ebb, flood=next_state.flood,
            )
            self._insert_checkpoint(committed_state, now)
            self._insert_audit(
                "BACKFILL_COMMIT", target_ver, current_rev,
                {"shard_id": shard_id, "idempotency_key": idempotency_key, "active_rule_version": active_ver}, now,
            )
            return ShardCommitOutcome(
                commit_id=commit_id, shard_id=shard_id, rule_version=target_ver,
                lock_rev=current_rev, deduplicated=False, payload_digest=digest,
                summary=summary, model_state=committed_state,
            )

    def _persist_reconciliation_txn(
        self,
        *,
        report: dict[str, Any],
        run_id: str,
        idempotency_key: str | None,
        trigger_type: str,
        trigger_ref: str,
        rule_version: str,
        expected_lock_rev: int | None,
        bump_active_rev: bool,
        rebuilt_state: BidirectionalModelState,
        full_summary: RunnerPowerSummary,
        phase_summaries: Sequence[RunnerPowerSummary],
        scope: Mapping[str, Any],
        plan: Mapping[str, Any],
        output_totals: Mapping[str, float],
        record_count: int,
        shard_count: int,
        digest: str,
        alert_upserts: Sequence[Mapping[str, Any]],
        alert_corrections: Sequence[Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Shared atomic persistence for an authoritative reconciliation/rebuild run."""
        with self._immediate_tx():
            if idempotency_key:
                dup = self._conn.execute(
                    "SELECT run_id, report_json FROM reconciliation_runs WHERE idempotency_key = ?;",
                    (idempotency_key,),
                ).fetchone()
                if dup is not None:
                    return {
                        "deduplicated": True, "run_id": str(dup["run_id"]),
                        "report": json.loads(str(dup["report_json"])),
                    }

            meta = self._conn.execute("SELECT active_rule_version, lock_rev FROM ledger_meta WHERE id = 1;").fetchone()
            active_ver, current_rev = str(meta["active_rule_version"]), int(meta["lock_rev"])
            now = _now_ms()
            if bump_active_rev:
                if expected_lock_rev is not None and current_rev != expected_lock_rev:
                    raise OptimisticLockConflict(
                        f"optimistic lock conflict: expected={expected_lock_rev}, actual={current_rev}"
                    )
                target_ver = active_ver
                new_rev = current_rev + 1
                state = BidirectionalModelState(
                    rule_version=target_ver, lock_rev=new_rev, epoch_seq=rebuilt_state.epoch_seq,
                    ebb=rebuilt_state.ebb, flood=rebuilt_state.flood,
                )
                self._insert_checkpoint(state, now)
                self._conn.execute(
                    "UPDATE ledger_meta SET lock_rev = ?, updated_at_ms = ? WHERE id = 1;", (new_rev, now),
                )
            else:
                target_ver = rule_version
                rule_row = self._conn.execute(
                    "SELECT is_fenced FROM tide_rule_versions WHERE rule_version = ?;", (target_ver,),
                ).fetchone()
                if rule_row is None:
                    raise LedgerNotFoundError(f"rebuild target rule_version not found: {target_ver}")
                if int(rule_row["is_fenced"]) == 1:
                    raise StaleVersionRejectedError(f"cannot rebuild fenced rule_version: {target_ver}")
                new_rev = current_rev
                state = BidirectionalModelState(
                    rule_version=target_ver, lock_rev=new_rev, epoch_seq=rebuilt_state.epoch_seq,
                    ebb=rebuilt_state.ebb, flood=rebuilt_state.flood,
                )
                self._insert_checkpoint(state, now)

            snapshot_cur = self._conn.execute(
                "INSERT INTO generation_snapshots (rule_version, lock_rev, reconciliation_id, granularity, "
                "summary_json, phase_summaries_json, output_totals_json, record_count, shard_count, digest, created_at_ms) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);",
                (
                    target_ver, new_rev, run_id, str(plan.get("selected_granularity", "station")),
                    json.dumps(full_summary.to_dict(), sort_keys=True),
                    json.dumps([s.to_dict() for s in phase_summaries], sort_keys=True),
                    json.dumps(dict(output_totals), sort_keys=True, default=str),
                    int(record_count), int(shard_count), digest, now,
                ),
            )
            snapshot_id = int(snapshot_cur.lastrowid or 0)

            for alert in alert_upserts:
                self._upsert_alert_row(self._conn, alert, now)
            for correction in alert_corrections:
                self._conn.execute(
                    "UPDATE alert_records SET status = 'CORRECTED', resolved_rev = ?, reconciliation_id = ?, "
                    "conclusion = ?, updated_at_ms = ? WHERE alert_key = ? AND status = 'OPEN';",
                    (
                        new_rev, run_id,
                        str(correction.get("correction_reason", "corrected_by_reconciliation")), now,
                        str(correction["alert_key"]),
                    ),
                )

            self._conn.execute(
                "INSERT INTO reconciliation_runs (run_id, idempotency_key, trigger_type, trigger_ref, rule_version, "
                "scope_json, plan_json, report_json, status, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'completed', ?);",
                (
                    run_id, idempotency_key, trigger_type, trigger_ref, target_ver,
                    json.dumps(dict(scope), sort_keys=True, default=str),
                    json.dumps(dict(plan), sort_keys=True, default=str),
                    json.dumps(report, sort_keys=True, default=str), now,
                ),
            )
            self._insert_audit(
                "RECONCILE_REPAIR" if bump_active_rev else "VERSION_REBUILD",
                target_ver, new_rev,
                {
                    "run_id": run_id, "trigger_type": trigger_type, "trigger_ref": trigger_ref,
                    "granularity": plan.get("selected_granularity"),
                    "scope_shard_count": len(scope.get("shard_ids", [])),
                    "digest": digest, "within_limits": report.get("within_limits"),
                },
                now,
            )
            return {
                "deduplicated": False, "run_id": run_id, "lock_rev": new_rev,
                "snapshot_id": snapshot_id, "state": state, "rule_version": target_ver,
            }

    def commit_active_reconciliation(self, **kwargs: Any) -> dict[str, Any]:
        """Atomically persist an active-version repair: checkpoint, generation snapshot, alerts, run evidence."""
        return self._persist_reconciliation_txn(bump_active_rev=True, **kwargs)

    def commit_version_rebuild(self, **kwargs: Any) -> dict[str, Any]:
        """Atomically rebuild a non-active (historical) version without touching the active pointer/revision."""
        return self._persist_reconciliation_txn(bump_active_rev=False, **kwargs)
