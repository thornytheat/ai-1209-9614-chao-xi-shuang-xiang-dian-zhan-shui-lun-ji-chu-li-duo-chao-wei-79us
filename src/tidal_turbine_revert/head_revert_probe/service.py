from __future__ import annotations

from pathlib import Path
import random
import time
import tracemalloc
from typing import Sequence

from tidal_turbine_revert.cavitation_drift_gate.contracts import CavitationPolicy
from tidal_turbine_revert.cavitation_drift_gate.service import (
    assess_drift_and_fence,
    create_version_fence,
    is_accumulator_fenced,
    is_model_state_fenced,
    record_rollback_fence,
)
from tidal_turbine_revert.ebb_flood_stepper.contracts import StepperConfig, VersionEpochMismatchError
from tidal_turbine_revert.ebb_flood_stepper.service import (
    init_model_state,
    rebase_state_for_version,
    step_bidirectional_efficiency,
)
from tidal_turbine_revert.runner_power_sum.contracts import RunnerPowerSummary
from tidal_turbine_revert.runner_power_sum.service import (
    accumulator_to_summary,
    empty_accumulator,
    fold_masked_samples,
    fold_shards_tree,
    merge_accumulators,
    reduce_in_microbatches,
)
from tidal_turbine_revert.slack_tide_mask.contracts import TideTableRule
from tidal_turbine_revert.slack_tide_mask.service import apply_slack_tide_mask
from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord
from tidal_turbine_revert.sluice_head_feed.service import (
    build_synthetic_tidal_stream,
    ingest_telemetry_batch,
    slice_by_shard,
    slice_by_tidal_phase,
)
from tidal_turbine_revert.tidal_wal_ledger.contracts import StaleVersionRejectedError
from tidal_turbine_revert.tidal_wal_ledger.service import TidalWalLedger

from .contracts import LinearBenchReport, ParityProbeResult, RollbackIsolationProbeResult


def _summary_max_diff(a: RunnerPowerSummary, b: RunnerPowerSummary) -> float:
    if a.active_count != b.active_count or a.masked_count != b.masked_count:
        return float("inf")
    diffs = [
        abs(a.total_weight - b.total_weight),
        abs(a.power_mean - b.power_mean),
        abs(a.net_head_mean - b.net_head_mean),
        abs(a.head_variance - b.head_variance),
        abs(a.efficiency_ratio - b.efficiency_ratio),
    ]
    diffs.extend(abs(x - y) for x, y in zip(a.weighted_feature_means, b.weighted_feature_means))
    return max(diffs)


def verify_five_way_parity(
    records: Sequence[TurbineTelemetryRecord],
    rule: TideTableRule,
    *,
    micro_batch_size: int = 5,
    shuffle_seed: int = 42,
) -> ParityProbeResult:
    """Verify numerical parity across full-batch, single-item, micro-batch, shuffled, and multi-shard folds."""
    full_samples = apply_slack_tide_mask(records, rule).samples
    full_summary = accumulator_to_summary(
        fold_masked_samples(full_samples, rule_version=rule.rule_version),
        variance_floor=rule.variance_floor,
    )

    single_acc = empty_accumulator(rule.rule_version)
    for sample in full_samples:
        single_acc = merge_accumulators(single_acc, fold_masked_samples((sample,), rule_version=rule.rule_version))
    single_summary = accumulator_to_summary(single_acc, variance_floor=rule.variance_floor)

    batches = reduce_in_microbatches(full_samples, batch_size=micro_batch_size, rule_version=rule.rule_version)
    micro_summary = accumulator_to_summary(
        fold_shards_tree([b.accumulator for b in batches], rule_version=rule.rule_version),
        variance_floor=rule.variance_floor,
    )

    shuffled_records = list(records)
    random.Random(shuffle_seed).shuffle(shuffled_records)
    shuf_summary = accumulator_to_summary(
        fold_masked_samples(apply_slack_tide_mask(shuffled_records, rule).samples, rule_version=rule.rule_version),
        variance_floor=rule.variance_floor,
    )

    shard_accs = [
        fold_masked_samples(apply_slack_tide_mask(recs, rule).samples, rule_version=rule.rule_version)
        for recs in slice_by_shard(records).values()
    ]
    shard_summary = accumulator_to_summary(
        fold_shards_tree(shard_accs, rule_version=rule.rule_version),
        variance_floor=rule.variance_floor,
    )

    d_single = _summary_max_diff(full_summary, single_summary)
    d_micro = _summary_max_diff(full_summary, micro_summary)
    d_shuf = _summary_max_diff(full_summary, shuf_summary)
    d_shard = _summary_max_diff(full_summary, shard_summary)
    return ParityProbeResult(
        passed=max(d_single, d_micro, d_shuf, d_shard) <= 1e-12,
        rule_version=rule.rule_version,
        item_count=len(records),
        active_count=full_summary.active_count,
        masked_count=full_summary.masked_count,
        single_vs_full_diff=d_single,
        micro_vs_full_diff=d_micro,
        shuffle_vs_full_diff=d_shuf,
        shard_tree_vs_full_diff=d_shard,
        full_summary=full_summary,
    )


def verify_rollback_isolation(db_path: str | Path = ":memory:") -> RollbackIsolationProbeResult:
    """Simulate rule upgrade, cavitation fault injection, rollback, and cross-module isolation."""
    baseline_ver, corrupt_ver = "tide-v1.0", "tide-v2.0-unstable"
    base_rule = TideTableRule(rule_version=baseline_ver, lock_rev=1)
    corrupt_rule = TideTableRule(
        rule_version=corrupt_ver, lock_rev=2, ebb_head_scale=1.65, flood_head_scale=1.55, cavitation_limit=0.65,
    )

    ledger = TidalWalLedger(db_path)
    try:
        snap = ledger.bootstrap_default_rule(base_rule)
        stepper_cfg, policy = StepperConfig(), CavitationPolicy()
        intake = ingest_telemetry_batch(build_synthetic_tidal_stream(30, rule_seed=5, include_slack=True))
        ebb_records = slice_by_tidal_phase(intake.accepted, "ebb")
        ebb_acc_v1 = fold_masked_samples(apply_slack_tide_mask(ebb_records, snap.active_rule).samples, rule_version=baseline_ver, tidal_phase="ebb")
        ebb_sum_v1 = accumulator_to_summary(ebb_acc_v1)
        step_v1 = step_bidirectional_efficiency(snap.model_state, ebb_sum_v1, stepper_cfg)
        commit_v1 = ledger.commit_shard_and_checkpoint("ebb-baseline", "probe-v1-ebb", ebb_acc_v1, ebb_sum_v1, step_v1.next_state, snap.lock_rev)

        snap_v2 = ledger.publish_rule_version(corrupt_rule, expected_lock_rev=commit_v1.lock_rev)
        fence = create_version_fence(snap_v2.active_rule.rule_version, snap_v2.lock_rev)
        faulty_records = [
            TurbineTelemetryRecord(
                unit_id=rec.unit_id, ts_ms=rec.ts_ms + 50_000, record_seq=rec.record_seq + 100,
                shard_id="ebb-corrupt-v2", tidal_phase=rec.tidal_phase,
                head_upstream_m=rec.head_upstream_m + 18.0, head_downstream_m=rec.head_downstream_m,
                blade_pitch_deg=rec.blade_pitch_deg, gate_opening_pct=rec.gate_opening_pct,
                runner_rpm=rec.runner_rpm, power_mw=rec.power_mw + 45.0,
                cavitation_index=1.45 if rec.status == "active" else 0.0,
                unit_weight=rec.unit_weight, status=rec.status,
            )
            for rec in ebb_records
        ]
        stale_acc_v2 = fold_masked_samples(apply_slack_tide_mask(faulty_records, snap_v2.active_rule).samples, rule_version=corrupt_ver, tidal_phase="ebb")
        stale_sum_v2 = accumulator_to_summary(stale_acc_v2)
        stale_step_v2 = step_bidirectional_efficiency(snap_v2.model_state, stale_sum_v2, stepper_cfg)
        commit_v2 = ledger.commit_shard_and_checkpoint("ebb-corrupt-v2", "probe-v2-corrupt", stale_acc_v2, stale_sum_v2, stale_step_v2.next_state, snap_v2.lock_rev)

        drift = assess_drift_and_fence(faulty_records, stale_sum_v2, stale_step_v2.next_state, fence, policy)
        if not drift.rollback_recommended:
            return RollbackIsolationProbeResult(False, baseline_ver, corrupt_ver, corrupt_ver, False, False, False, commit_v2.lock_rev)

        rb = ledger.rollback_to_version(baseline_ver, expected_lock_rev=commit_v2.lock_rev, reason="cavitation_probe_fault")
        fence = record_rollback_fence(fence, rb.fenced_versions, rb.restored_rule.rule_version, rb.lock_rev, rb.quarantined_shards)
        restored_state = rebase_state_for_version(rb.restored_state, rb.restored_rule.rule_version, rb.lock_rev, reset_weights=False)

        acc_fenced, _ = is_accumulator_fenced(stale_acc_v2, fence)
        model_fenced, _ = is_model_state_fenced(stale_step_v2.next_state, fence)
        ledger_blocked = stepper_blocked = False
        try:
            ledger.commit_shard_and_checkpoint("late-corrupt-v2", "probe-v2-late", stale_acc_v2, stale_sum_v2, restored_state, rb.lock_rev)
        except StaleVersionRejectedError:
            ledger_blocked = True
        try:
            step_bidirectional_efficiency(restored_state, stale_sum_v2, stepper_cfg)
        except VersionEpochMismatchError:
            stepper_blocked = True

        re_sum = accumulator_to_summary(fold_masked_samples(apply_slack_tide_mask(ebb_records, rb.restored_rule).samples, rule_version=baseline_ver, tidal_phase="ebb"))
        clean_replay_parity = _summary_max_diff(ebb_sum_v1, re_sum) <= 1e-12
        stale_rejected = acc_fenced and ledger_blocked and stepper_blocked
        return RollbackIsolationProbeResult(
            passed=stale_rejected and model_fenced and clean_replay_parity,
            baseline_version=baseline_ver, corrupted_version=corrupt_ver, restored_version=rb.restored_rule.rule_version,
            stale_accumulator_rejected=stale_rejected, stale_model_rejected=model_fenced,
            clean_replay_parity=clean_replay_parity, lock_rev=rb.lock_rev,
        )
    finally:
        ledger.close()


def run_linear_bench_probe(item_count: int = 400) -> LinearBenchReport:
    """Measure end-to-end linear ingestion, masking, reduction, and parity latency and memory."""
    rule = TideTableRule(rule_version="tide-v1.0", lock_rev=1)
    records = build_synthetic_tidal_stream(item_count, include_slack=True, include_future_leak=False)
    tracemalloc.start()
    t0 = time.perf_counter()
    intake = ingest_telemetry_batch(records)
    parity = verify_five_way_parity(intake.accepted, rule, micro_batch_size=8)
    state = init_model_state(rule.rule_version, rule.lock_rev)
    for phase in ("ebb", "flood"):
        phase_recs = slice_by_tidal_phase(intake.accepted, phase)
        acc = fold_masked_samples(apply_slack_tide_mask(phase_recs, rule).samples, rule_version=rule.rule_version, tidal_phase=phase)
        state = step_bidirectional_efficiency(state, accumulator_to_summary(acc), StepperConfig()).next_state
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    throughput = (item_count / (elapsed_ms / 1000.0)) if elapsed_ms > 0.0 else 0.0
    return LinearBenchReport(items=item_count, elapsed_ms=elapsed_ms, peak_kib=peak_bytes / 1024.0, throughput_items_per_sec=throughput, parity_ok=parity.passed)
