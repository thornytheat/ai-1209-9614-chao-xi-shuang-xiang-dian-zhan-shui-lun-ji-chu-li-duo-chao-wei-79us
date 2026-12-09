from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from tidal_turbine_revert.ebb_flood_stepper import StepperConfig, step_bidirectional_efficiency
from tidal_turbine_revert.runner_power_sum import accumulator_to_summary, fold_masked_samples
from tidal_turbine_revert.slack_tide_mask import TideTableRule, apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed import build_synthetic_tidal_stream, slice_by_tidal_phase
from tidal_turbine_revert.tidal_wal_ledger import (
    IdempotencyMismatchError,
    OptimisticLockConflict,
    StaleVersionRejectedError,
    TidalWalLedger,
)


class TestTidalWalLedger(unittest.TestCase):
    def setUp(self) -> None:
        self.rule_v1 = TideTableRule(rule_version="tide-v1.0", lock_rev=1)
        self.ledger = TidalWalLedger(":memory:")
        self.snap = self.ledger.bootstrap_default_rule(self.rule_v1)

    def tearDown(self) -> None:
        self.ledger.close()

    def _build_phase_commit(self, rule: TideTableRule, seed: int, state):
        recs = slice_by_tidal_phase(build_synthetic_tidal_stream(20, rule_seed=seed), "ebb")
        acc = fold_masked_samples(apply_slack_tide_mask(recs, rule).samples, rule_version=rule.rule_version, tidal_phase="ebb")
        summary = accumulator_to_summary(acc)
        step = step_bidirectional_efficiency(state, summary, StepperConfig())
        return acc, summary, step.next_state

    def test_wal_journal_mode_enabled_on_file_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = Path(tmp) / "tidal.sqlite3"
            file_ledger = TidalWalLedger(db_file)
            try:
                snap = file_ledger.bootstrap_default_rule(self.rule_v1)
                self.assertEqual(snap.journal_mode.lower(), "wal")
            finally:
                file_ledger.close()

    def test_optimistic_lock_conflict_on_stale_expected_rev(self) -> None:
        acc, summary, next_state = self._build_phase_commit(self.rule_v1, 3, self.snap.model_state)
        self.ledger.commit_shard_and_checkpoint("s1", "k1", acc, summary, next_state, expected_lock_rev=1)
        with self.assertRaises(OptimisticLockConflict):
            self.ledger.commit_shard_and_checkpoint("s2", "k2", acc, summary, next_state, expected_lock_rev=1)

    def test_idempotency_key_deduplicates_exact_replay_and_rejects_mismatch(self) -> None:
        acc, summary, next_state = self._build_phase_commit(self.rule_v1, 5, self.snap.model_state)
        first = self.ledger.commit_shard_and_checkpoint("s1", "idem-1", acc, summary, next_state, expected_lock_rev=1)
        replay = self.ledger.commit_shard_and_checkpoint("s1", "idem-1", acc, summary, next_state, expected_lock_rev=99)
        self.assertFalse(first.deduplicated)
        self.assertTrue(replay.deduplicated)
        self.assertEqual(replay.commit_id, first.commit_id)

        other_acc, _, _ = self._build_phase_commit(self.rule_v1, 9, self.snap.model_state)
        with self.assertRaises(IdempotencyMismatchError):
            self.ledger.commit_shard_and_checkpoint("s1", "idem-1", other_acc, summary, next_state, expected_lock_rev=2)

    def test_retract_shard_recomputes_remaining_committed_state(self) -> None:
        acc1, sum1, st1 = self._build_phase_commit(self.rule_v1, 2, self.snap.model_state)
        c1 = self.ledger.commit_shard_and_checkpoint("s1", "k-s1", acc1, sum1, st1, expected_lock_rev=1)
        acc2, sum2, st2 = self._build_phase_commit(self.rule_v1, 7, c1.model_state)
        c2 = self.ledger.commit_shard_and_checkpoint("s2", "k-s2", acc2, sum2, st2, expected_lock_rev=c1.lock_rev)

        retract = self.ledger.retract_shard("s2", expected_lock_rev=c2.lock_rev)
        self.assertEqual(retract.remaining_shard_count, 1)
        self.assertAlmostEqual(retract.recomputed_summary.power_mean, sum1.power_mean, places=12)

    def test_rollback_quarantines_superseded_checkpoints_and_shards(self) -> None:
        rule_v2 = TideTableRule(rule_version="tide-v2.0", lock_rev=2, ebb_head_scale=1.4)
        snap_v2 = self.ledger.publish_rule_version(rule_v2, expected_lock_rev=1)
        acc2, sum2, st2 = self._build_phase_commit(rule_v2, 4, snap_v2.model_state)
        c2 = self.ledger.commit_shard_and_checkpoint("s-v2", "k-v2", acc2, sum2, st2, expected_lock_rev=snap_v2.lock_rev)

        rb = self.ledger.rollback_to_version("tide-v1.0", expected_lock_rev=c2.lock_rev)
        self.assertEqual(rb.restored_rule.rule_version, "tide-v1.0")
        self.assertIn("tide-v2.0", rb.fenced_versions)
        self.assertIn("s-v2", rb.quarantined_shards)
        self.assertGreaterEqual(rb.quarantined_checkpoints, 2)

    def test_commit_to_fenced_version_rejected(self) -> None:
        rule_v2 = TideTableRule(rule_version="tide-v2.0", lock_rev=2)
        snap_v2 = self.ledger.publish_rule_version(rule_v2, expected_lock_rev=1)
        acc2, sum2, st2 = self._build_phase_commit(rule_v2, 6, snap_v2.model_state)
        rb = self.ledger.rollback_to_version("tide-v1.0", expected_lock_rev=snap_v2.lock_rev)
        with self.assertRaises(StaleVersionRejectedError):
            self.ledger.commit_shard_and_checkpoint("late-v2", "k-late", acc2, sum2, st2, expected_lock_rev=rb.lock_rev)

    def test_audit_events_record_bootstrap_publish_and_rollback(self) -> None:
        rule_v2 = TideTableRule(rule_version="tide-v2.0", lock_rev=2)
        snap_v2 = self.ledger.publish_rule_version(rule_v2, expected_lock_rev=1)
        self.ledger.rollback_to_version("tide-v1.0", expected_lock_rev=snap_v2.lock_rev)
        events = self.ledger.list_audit_events()
        types = [e["event_type"] for e in events]
        self.assertIn("BOOTSTRAP", types)
        self.assertIn("PUBLISH_RULE", types)
        self.assertIn("VERSION_ROLLBACK", types)


if __name__ == "__main__":
    unittest.main()
