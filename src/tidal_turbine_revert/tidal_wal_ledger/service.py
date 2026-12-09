from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Iterator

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
            return LedgerSnapshot(
                active_rule=self._load_rule_row(active_ver, lock_rev, is_active=True),
                lock_rev=lock_rev,
                model_state=self._load_latest_clean_state(active_ver, lock_rev),
                fenced_versions=tuple(str(r["rule_version"]) for r in fenced),
                quarantined_shards=tuple(str(r["shard_id"]) for r in quarantined),
                committed_shard_count=int(cnt_row["cnt"]) if cnt_row else 0,
                journal_mode=self._journal_mode,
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

    def commit_shard_and_checkpoint(
        self,
        shard_id: str,
        idempotency_key: str,
        accumulator: RunnerAccumulator,
        summary: RunnerPowerSummary,
        next_state: BidirectionalModelState,
        expected_lock_rev: int,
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
            committed_state = BidirectionalModelState(
                rule_version=next_state.rule_version, lock_rev=new_rev,
                epoch_seq=next_state.epoch_seq, ebb=next_state.ebb, flood=next_state.flood,
            )
            self._insert_checkpoint(committed_state, now)
            self._conn.execute("UPDATE ledger_meta SET lock_rev = ?, updated_at_ms = ? WHERE id = 1;", (new_rev, now))
            self._insert_audit("SHARD_COMMIT", active_ver, new_rev, {"shard_id": shard_id, "idempotency_key": idempotency_key}, now)
            return ShardCommitOutcome(
                commit_id=int(cur.lastrowid or 0), shard_id=shard_id, rule_version=active_ver,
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
