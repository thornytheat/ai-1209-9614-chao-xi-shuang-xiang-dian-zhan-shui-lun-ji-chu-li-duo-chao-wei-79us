from __future__ import annotations

from decimal import Decimal, localcontext
from typing import Iterable, Sequence

from tidal_turbine_revert.slack_tide_mask.contracts import MaskedTurbineSample

from .contracts import RunnerAccumulator, RunnerPowerSummary, ShardReductionBatch

DECIMAL_PREC = 64


def _dec(val: str | float | int) -> Decimal:
    return Decimal(str(val))


def empty_accumulator(
    rule_version: str,
    tidal_phase: str = "all",
    *,
    masked_count: int = 0,
    shard_ids: tuple[str, ...] = (),
) -> RunnerAccumulator:
    """Create a neutral identity accumulator bound to a rule version."""
    return RunnerAccumulator(
        rule_version=rule_version,
        tidal_phase=tidal_phase,
        active_count=0,
        masked_count=masked_count,
        weight_dec="0",
        power_sum_dec="0",
        net_head_sum_dec="0",
        head_anchor_dec=None,
        head_shifted_sum_dec="0",
        head_shifted_sq_dec="0",
        feature_sums_dec=("0", "0", "0", "0"),
        shard_ids=shard_ids,
    )


def fold_masked_samples(
    samples: Iterable[MaskedTurbineSample],
    *,
    rule_version: str,
    tidal_phase: str = "all",
) -> RunnerAccumulator:
    """Deterministically accumulate masked turbine samples using canonical ordering and high-precision arithmetic."""
    ordered = sorted(samples, key=lambda s: s.source_key)
    for sample in ordered:
        if sample.rule_version != rule_version:
            raise ValueError(f"rule_version mismatch: expected={rule_version}, got={sample.rule_version}")

    with localcontext() as ctx:
        ctx.prec = DECIMAL_PREC
        active_count = 0
        masked_count = 0
        total_w = power_sum = net_head_sum = shifted_sum = shifted_sq = Decimal("0")
        anchor: Decimal | None = None
        f_sums = [Decimal("0")] * 4
        shard_set: set[str] = set()

        for sample in ordered:
            shard_set.add(sample.shard_id)
            if not sample.is_active or sample.effective_weight <= 0.0:
                masked_count += 1
                continue
            active_count += 1
            w = _dec(sample.effective_weight)
            total_w += w
            power_sum += w * _dec(sample.power_mw)
            net_head_sum += w * _dec(sample.scaled_net_head)
            head_val = _dec(sample.head_elevation_sample)
            if anchor is None:
                anchor = head_val
            delta = head_val - anchor
            shifted_sum += w * delta
            shifted_sq += w * delta * delta
            for dim in range(4):
                f_sums[dim] += w * _dec(sample.features[dim])

        return RunnerAccumulator(
            rule_version=rule_version,
            tidal_phase=tidal_phase,
            active_count=active_count,
            masked_count=masked_count,
            weight_dec=str(total_w),
            power_sum_dec=str(power_sum),
            net_head_sum_dec=str(net_head_sum),
            head_anchor_dec=None if anchor is None else str(anchor),
            head_shifted_sum_dec=str(shifted_sum),
            head_shifted_sq_dec=str(shifted_sq),
            feature_sums_dec=(str(f_sums[0]), str(f_sums[1]), str(f_sums[2]), str(f_sums[3])),
            shard_ids=tuple(sorted(shard_set)),
        )


def merge_accumulators(left: RunnerAccumulator, right: RunnerAccumulator) -> RunnerAccumulator:
    """Associatively merge two accumulators of identical rule_version without precision loss."""
    if left.rule_version != right.rule_version:
        raise ValueError(f"cannot merge across versions: {left.rule_version} != {right.rule_version}")
    phase = left.tidal_phase if left.tidal_phase == right.tidal_phase else "all"
    merged_shards = tuple(sorted(set(left.shard_ids) | set(right.shard_ids)))
    if left.active_count == 0 and right.active_count == 0:
        return empty_accumulator(
            left.rule_version, phase,
            masked_count=left.masked_count + right.masked_count, shard_ids=merged_shards,
        )

    with localcontext() as ctx:
        ctx.prec = DECIMAL_PREC
        w_l, w_r = _dec(left.weight_dec), _dec(right.weight_dec)
        total_w = w_l + w_r
        power_sum = _dec(left.power_sum_dec) + _dec(right.power_sum_dec)
        net_head_sum = _dec(left.net_head_sum_dec) + _dec(right.net_head_sum_dec)
        f_sums = tuple(str(_dec(left.feature_sums_dec[d]) + _dec(right.feature_sums_dec[d])) for d in range(4))

        if left.head_anchor_dec is None:
            anchor = _dec(right.head_anchor_dec or "0")
            shifted_sum, shifted_sq = _dec(right.head_shifted_sum_dec), _dec(right.head_shifted_sq_dec)
        elif right.head_anchor_dec is None:
            anchor = _dec(left.head_anchor_dec)
            shifted_sum, shifted_sq = _dec(left.head_shifted_sum_dec), _dec(left.head_shifted_sq_dec)
        else:
            a_l, a_r = _dec(left.head_anchor_dec), _dec(right.head_anchor_dec)
            anchor = a_l if a_l <= a_r else a_r
            d_l, d_r = a_l - anchor, a_r - anchor
            s_l, s_r = _dec(left.head_shifted_sum_dec), _dec(right.head_shifted_sum_dec)
            q_l, q_r = _dec(left.head_shifted_sq_dec), _dec(right.head_shifted_sq_dec)
            shifted_sum = (s_l + w_l * d_l) + (s_r + w_r * d_r)
            shifted_sq = (q_l + Decimal("2") * d_l * s_l + w_l * d_l * d_l) + (
                q_r + Decimal("2") * d_r * s_r + w_r * d_r * d_r
            )

        return RunnerAccumulator(
            rule_version=left.rule_version,
            tidal_phase=phase,
            active_count=left.active_count + right.active_count,
            masked_count=left.masked_count + right.masked_count,
            weight_dec=str(total_w),
            power_sum_dec=str(power_sum),
            net_head_sum_dec=str(net_head_sum),
            head_anchor_dec=str(anchor),
            head_shifted_sum_dec=str(shifted_sum),
            head_shifted_sq_dec=str(shifted_sq),
            feature_sums_dec=(f_sums[0], f_sums[1], f_sums[2], f_sums[3]),
            shard_ids=merged_shards,
        )


def retract_shard_accumulator(total: RunnerAccumulator, shard_acc: RunnerAccumulator) -> RunnerAccumulator:
    """Subtract a retracted shard accumulator from an aggregate accumulator cleanly."""
    if total.rule_version != shard_acc.rule_version:
        raise ValueError(f"cannot retract across versions: {total.rule_version} != {shard_acc.rule_version}")
    remaining_shards = tuple(s for s in total.shard_ids if s not in set(shard_acc.shard_ids))
    new_active = max(0, total.active_count - shard_acc.active_count)
    new_masked = max(0, total.masked_count - shard_acc.masked_count)
    if new_active == 0:
        return empty_accumulator(
            total.rule_version, total.tidal_phase, masked_count=new_masked, shard_ids=remaining_shards,
        )

    with localcontext() as ctx:
        ctx.prec = DECIMAL_PREC
        w_t, w_s = _dec(total.weight_dec), _dec(shard_acc.weight_dec)
        rem_w = w_t - w_s
        if rem_w <= Decimal("0"):
            return empty_accumulator(total.rule_version, total.tidal_phase, shard_ids=remaining_shards)
        power_sum = _dec(total.power_sum_dec) - _dec(shard_acc.power_sum_dec)
        net_head_sum = _dec(total.net_head_sum_dec) - _dec(shard_acc.net_head_sum_dec)
        f_sums = tuple(str(_dec(total.feature_sums_dec[d]) - _dec(shard_acc.feature_sums_dec[d])) for d in range(4))

        if total.head_anchor_dec is None or shard_acc.head_anchor_dec is None:
            shifted_sum, shifted_sq = _dec(total.head_shifted_sum_dec), _dec(total.head_shifted_sq_dec)
        else:
            delta = _dec(shard_acc.head_anchor_dec) - _dec(total.head_anchor_dec)
            s_s, q_s = _dec(shard_acc.head_shifted_sum_dec), _dec(shard_acc.head_shifted_sq_dec)
            shifted_sum = _dec(total.head_shifted_sum_dec) - (s_s + w_s * delta)
            shifted_sq = max(
                Decimal("0"),
                _dec(total.head_shifted_sq_dec) - (q_s + Decimal("2") * delta * s_s + w_s * delta * delta),
            )

        return RunnerAccumulator(
            rule_version=total.rule_version,
            tidal_phase=total.tidal_phase,
            active_count=new_active,
            masked_count=new_masked,
            weight_dec=str(rem_w),
            power_sum_dec=str(power_sum),
            net_head_sum_dec=str(net_head_sum),
            head_anchor_dec=total.head_anchor_dec,
            head_shifted_sum_dec=str(shifted_sum),
            head_shifted_sq_dec=str(shifted_sq),
            feature_sums_dec=(f_sums[0], f_sums[1], f_sums[2], f_sums[3]),
            shard_ids=remaining_shards,
        )


def accumulator_to_summary(acc: RunnerAccumulator, *, variance_floor: float = 1e-9) -> RunnerPowerSummary:
    """Finalize exact accumulator state into a RunnerPowerSummary with zero-division guards."""
    if acc.active_count <= 0:
        return RunnerPowerSummary(
            rule_version=acc.rule_version, tidal_phase=acc.tidal_phase,
            active_count=0, masked_count=acc.masked_count, total_weight=0.0,
            power_mean=0.0, net_head_mean=0.0, head_variance=0.0,
            efficiency_ratio=0.0, weighted_feature_means=(0.0, 0.0, 0.0, 0.0), shard_ids=acc.shard_ids,
        )

    with localcontext() as ctx:
        ctx.prec = DECIMAL_PREC
        w = _dec(acc.weight_dec)
        if w <= Decimal("0"):
            return accumulator_to_summary(empty_accumulator(acc.rule_version, acc.tidal_phase), variance_floor=variance_floor)
        power_mean_dec = _dec(acc.power_sum_dec) / w
        net_head_mean_dec = _dec(acc.net_head_sum_dec) / w
        s, q = _dec(acc.head_shifted_sum_dec), _dec(acc.head_shifted_sq_dec)
        raw_var = max(Decimal("0"), (q / w) - (s / w) ** 2)
        eff_ratio = float(power_mean_dec) / max(float(net_head_mean_dec), variance_floor)
        f_means = tuple(float(_dec(acc.feature_sums_dec[d]) / w) for d in range(4))
        return RunnerPowerSummary(
            rule_version=acc.rule_version,
            tidal_phase=acc.tidal_phase,
            active_count=acc.active_count,
            masked_count=acc.masked_count,
            total_weight=float(w),
            power_mean=float(power_mean_dec),
            net_head_mean=float(net_head_mean_dec),
            head_variance=float(raw_var),
            efficiency_ratio=eff_ratio,
            weighted_feature_means=(f_means[0], f_means[1], f_means[2], f_means[3]),
            shard_ids=acc.shard_ids,
        )


def fold_shards_tree(
    shards: Sequence[RunnerAccumulator], *, rule_version: str, tidal_phase: str = "all",
) -> RunnerAccumulator:
    """Pairwise tree-reduce shard accumulators deterministically."""
    if not shards:
        return empty_accumulator(rule_version, tidal_phase)
    current = list(shards)
    while len(current) > 1:
        current = [
            merge_accumulators(current[i], current[i + 1]) if i + 1 < len(current) else current[i]
            for i in range(0, len(current), 2)
        ]
    return current[0]


def reduce_in_microbatches(
    samples: Sequence[MaskedTurbineSample], *, batch_size: int, rule_version: str, tidal_phase: str = "all",
) -> list[ShardReductionBatch]:
    """Split canonically ordered samples into micro-batches and emit per-batch reduction artifacts."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    ordered = sorted(samples, key=lambda s: s.source_key)
    results: list[ShardReductionBatch] = []
    for idx in range(0, len(ordered), batch_size):
        chunk = ordered[idx : idx + batch_size]
        acc = fold_masked_samples(chunk, rule_version=rule_version, tidal_phase=tidal_phase)
        shard_label = chunk[0].shard_id if chunk else f"batch-{idx // batch_size}"
        results.append(
            ShardReductionBatch(
                shard_id=shard_label, rule_version=rule_version,
                accumulator=acc, summary=accumulator_to_summary(acc),
                metadata={"batch_index": idx // batch_size, "batch_len": len(chunk)},
            )
        )
    return results
