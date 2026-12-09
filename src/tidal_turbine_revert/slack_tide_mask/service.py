from __future__ import annotations

from decimal import Decimal, localcontext
import math
from typing import Iterable, Sequence

from tidal_turbine_revert.sluice_head_feed.contracts import TurbineTelemetryRecord

from .contracts import MaskEvaluationReport, MaskedTurbineSample, TideTableRule


def safe_rescaled_norm(values: Sequence[float]) -> float:
    """Compute Euclidean norm with max-abs exponent separation to avoid overflow or underflow."""
    if not values:
        return 0.0
    max_abs = max(abs(val) for val in values)
    if max_abs == 0.0:
        return 0.0
    if not math.isfinite(max_abs):
        return float("inf")
    scaled_sq = 0.0
    for val in values:
        ratio = val / max_abs
        scaled_sq += ratio * ratio
    return max_abs * math.sqrt(scaled_sq)


def evaluate_slack_mask(record: TurbineTelemetryRecord, rule: TideTableRule) -> tuple[bool, str]:
    """Determine whether a telemetry record represents active generation or a masked slot."""
    if record.status != "active":
        return False, f"status:{record.status}"
    if record.tidal_phase == "slack":
        return False, "phase:slack"
    if record.unit_weight <= 0.0:
        return False, "weight:zero"
    if record.gate_opening_pct <= rule.min_gate_opening_pct:
        return False, "gate:closed"
    phase_scale = rule.phase_scale(record.tidal_phase)
    raw_diff = abs(record.head_upstream_m - record.head_downstream_m)
    scaled_head = raw_diff * phase_scale
    if scaled_head < rule.min_active_head_m:
        return False, "head:below_min"
    return True, "active"


def mask_and_scale_record(
    record: TurbineTelemetryRecord,
    rule: TideTableRule,
) -> MaskedTurbineSample:
    """Apply slack-tide zeroing and dimensionless hydraulic scaling to a single telemetry record."""
    is_active, reason = evaluate_slack_mask(record, rule)
    if not is_active:
        return MaskedTurbineSample(
            source_key=record.canonical_key(),
            unit_id=record.unit_id,
            ts_ms=record.ts_ms,
            record_seq=record.record_seq,
            shard_id=record.shard_id,
            tidal_phase=record.tidal_phase,
            rule_version=rule.rule_version,
            is_active=False,
            mask_reason=reason,
            effective_weight=0.0,
            scaled_net_head=0.0,
            power_mw=0.0,
            head_elevation_sample=0.0,
            features=(0.0, 0.0, 0.0, 0.0),
        )

    phase_scale = rule.phase_scale(record.tidal_phase)
    directional_head = (
        record.head_upstream_m - record.head_downstream_m
        if record.tidal_phase == "ebb"
        else record.head_downstream_m - record.head_upstream_m
    )
    signed_head = abs(directional_head) * phase_scale
    pitch_rad = math.radians(record.blade_pitch_deg)
    pitch_cos = math.cos(pitch_rad)
    gate_ratio = record.gate_opening_pct / 100.0
    head_denom = max(math.sqrt(max(signed_head, rule.variance_floor)), math.sqrt(rule.variance_floor))
    tip_speed_ratio = (record.runner_rpm * 0.10471975511965977) / head_denom

    # Scale feature magnitudes stably when head reaches extreme micro/macro regimes.
    feature_scale = max(1.0, abs(signed_head))
    norm_head = signed_head / feature_scale if feature_scale > 1e6 else signed_head
    features = (
        float(norm_head),
        float(pitch_cos),
        float(gate_ratio),
        float(tip_speed_ratio),
    )

    return MaskedTurbineSample(
        source_key=record.canonical_key(),
        unit_id=record.unit_id,
        ts_ms=record.ts_ms,
        record_seq=record.record_seq,
        shard_id=record.shard_id,
        tidal_phase=record.tidal_phase,
        rule_version=rule.rule_version,
        is_active=True,
        mask_reason="active",
        effective_weight=float(record.unit_weight),
        scaled_net_head=float(signed_head),
        power_mw=float(record.power_mw),
        head_elevation_sample=float(record.head_upstream_m),
        features=features,
    )


def _active_feature_moments(
    active_samples: Sequence[MaskedTurbineSample],
    variance_floor: float,
) -> tuple[tuple[float, float, float, float], tuple[float, float, float, float]]:
    if not active_samples:
        return (0.0, 0.0, 0.0, 0.0), (0.0, 0.0, 0.0, 0.0)

    with localcontext() as ctx:
        ctx.prec = 50
        total_w = Decimal("0")
        anchors = [Decimal(str(active_samples[0].features[dim])) for dim in range(4)]
        shifted_sums = [Decimal("0") for _ in range(4)]
        for sample in active_samples:
            w = Decimal(str(sample.effective_weight))
            total_w += w
            for dim in range(4):
                shifted_sums[dim] += w * (Decimal(str(sample.features[dim])) - anchors[dim])

        if total_w <= Decimal("0"):
            return (0.0, 0.0, 0.0, 0.0), (0.0, 0.0, 0.0, 0.0)

        means_dec = [anchors[dim] + (shifted_sums[dim] / total_w) for dim in range(4)]
        var_sums = [Decimal("0") for _ in range(4)]
        for sample in active_samples:
            w = Decimal(str(sample.effective_weight))
            for dim in range(4):
                diff = Decimal(str(sample.features[dim])) - means_dec[dim]
                var_sums[dim] += w * diff * diff

        means = tuple(float(m) for m in means_dec)
        variances = tuple(
            max(float(var_sums[dim] / total_w), 0.0 if len(active_samples) <= 1 else variance_floor)
            for dim in range(4)
        )
        return (means[0], means[1], means[2], means[3]), (
            variances[0],
            variances[1],
            variances[2],
            variances[3],
        )


def apply_slack_tide_mask(
    records: Iterable[TurbineTelemetryRecord],
    rule: TideTableRule,
) -> MaskEvaluationReport:
    """Mask slack/offline/padding slots and compute active-only feature moments."""
    ordered = sorted(records, key=lambda rec: rec.canonical_key())
    samples = tuple(mask_and_scale_record(rec, rule) for rec in ordered)
    breakdown: dict[str, int] = {}
    active_samples: list[MaskedTurbineSample] = []
    for sample in samples:
        breakdown[sample.mask_reason] = breakdown.get(sample.mask_reason, 0) + 1
        if sample.is_active:
            active_samples.append(sample)

    means, variances = _active_feature_moments(active_samples, rule.variance_floor)
    return MaskEvaluationReport(
        rule_version=rule.rule_version,
        samples=samples,
        active_count=len(active_samples),
        masked_count=len(samples) - len(active_samples),
        reason_breakdown=breakdown,
        feature_means=means,
        feature_variances=variances,
    )


def standardize_active_features(
    report: MaskEvaluationReport,
    rule: TideTableRule,
) -> tuple[MaskedTurbineSample, ...]:
    """Standardize active sample features while preserving exact zero vectors on masked slots."""
    if report.rule_version != rule.rule_version:
        raise ValueError(
            f"rule_version mismatch: report={report.rule_version}, rule={rule.rule_version}"
        )
    scales = tuple(
        math.sqrt(max(var, rule.variance_floor)) for var in report.feature_variances
    )
    standardized: list[MaskedTurbineSample] = []
    for sample in report.samples:
        if not sample.is_active:
            standardized.append(sample)
            continue
        normed = tuple(
            (sample.features[dim] - report.feature_means[dim]) / scales[dim]
            for dim in range(4)
        )
        standardized.append(
            MaskedTurbineSample(
                source_key=sample.source_key,
                unit_id=sample.unit_id,
                ts_ms=sample.ts_ms,
                record_seq=sample.record_seq,
                shard_id=sample.shard_id,
                tidal_phase=sample.tidal_phase,
                rule_version=sample.rule_version,
                is_active=True,
                mask_reason=sample.mask_reason,
                effective_weight=sample.effective_weight,
                scaled_net_head=sample.scaled_net_head,
                power_mw=sample.power_mw,
                head_elevation_sample=sample.head_elevation_sample,
                features=(normed[0], normed[1], normed[2], normed[3]),
            )
        )
    return tuple(standardized)
