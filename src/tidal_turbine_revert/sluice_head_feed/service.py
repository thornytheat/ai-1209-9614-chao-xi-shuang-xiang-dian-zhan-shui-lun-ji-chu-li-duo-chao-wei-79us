from __future__ import annotations

from collections import defaultdict
import math
from typing import Any, Iterable, Mapping

from .contracts import (
    FeedIntakeReport,
    FeedValidationError,
    TurbineTelemetryRecord,
    VALID_STATUS_FLAGS,
    VALID_TIDAL_PHASES,
)


def _coerce_float(raw: Mapping[str, Any], key: str) -> float:
    if key not in raw:
        raise FeedValidationError(f"missing numeric field: {key}")
    try:
        value = float(raw[key])
    except (TypeError, ValueError) as exc:
        raise FeedValidationError(f"invalid numeric field {key}: {raw[key]!r}") from exc
    if not math.isfinite(value):
        raise FeedValidationError(f"non-finite numeric field {key}: {value!r}")
    return value


def _coerce_int(raw: Mapping[str, Any], key: str) -> int:
    if key not in raw:
        raise FeedValidationError(f"missing integer field: {key}")
    value = raw[key]
    if isinstance(value, bool):
        raise FeedValidationError(f"boolean not allowed for {key}")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise FeedValidationError(f"invalid integer field {key}: {value!r}") from exc
    if parsed < 0:
        raise FeedValidationError(f"negative integer field {key}: {parsed}")
    return parsed


def _coerce_str(raw: Mapping[str, Any], key: str) -> str:
    if key not in raw:
        raise FeedValidationError(f"missing string field: {key}")
    text = str(raw[key]).strip()
    if not text:
        raise FeedValidationError(f"empty string field: {key}")
    return text


def parse_telemetry_record(raw: TurbineTelemetryRecord | Mapping[str, Any]) -> TurbineTelemetryRecord:
    """Validate and normalize a raw sluice telemetry payload into TurbineTelemetryRecord."""
    if isinstance(raw, TurbineTelemetryRecord):
        if not raw.unit_id.strip() or not raw.shard_id.strip():
            raise FeedValidationError("unit_id and shard_id must be non-empty")
        if not raw.is_finite_physical():
            raise FeedValidationError(f"telemetry record out of physical bounds: {raw.unit_id}")
        return raw

    if not isinstance(raw, Mapping):
        raise FeedValidationError("telemetry record must be a mapping or TurbineTelemetryRecord")

    phase = _coerce_str(raw, "tidal_phase").lower()
    if phase not in VALID_TIDAL_PHASES:
        raise FeedValidationError(f"unsupported tidal_phase: {phase}")

    status = str(raw.get("status", "active")).strip().lower()
    if status not in VALID_STATUS_FLAGS:
        raise FeedValidationError(f"unsupported status flag: {status}")

    record = TurbineTelemetryRecord(
        unit_id=_coerce_str(raw, "unit_id"),
        ts_ms=_coerce_int(raw, "ts_ms"),
        record_seq=_coerce_int(raw, "record_seq"),
        shard_id=_coerce_str(raw, "shard_id"),
        tidal_phase=phase,
        head_upstream_m=_coerce_float(raw, "head_upstream_m"),
        head_downstream_m=_coerce_float(raw, "head_downstream_m"),
        blade_pitch_deg=_coerce_float(raw, "blade_pitch_deg"),
        gate_opening_pct=_coerce_float(raw, "gate_opening_pct"),
        runner_rpm=_coerce_float(raw, "runner_rpm"),
        power_mw=_coerce_float(raw, "power_mw"),
        cavitation_index=_coerce_float(raw, "cavitation_index"),
        unit_weight=_coerce_float(raw, "unit_weight"),
        status=status,
    )
    if not record.is_finite_physical():
        raise FeedValidationError(f"record failed physical bounds check: {record.unit_id}")
    return record


def canonicalize_records(records: Iterable[TurbineTelemetryRecord]) -> tuple[TurbineTelemetryRecord, ...]:
    """Return records sorted in canonical order for deterministic cross-shard reduction."""
    return tuple(sorted(records, key=lambda rec: rec.canonical_key()))


def slice_by_tidal_phase(
    records: Iterable[TurbineTelemetryRecord],
    phase: str,
) -> tuple[TurbineTelemetryRecord, ...]:
    """Extract canonicalized records belonging to a specific tidal phase."""
    normalized = phase.strip().lower()
    if normalized not in VALID_TIDAL_PHASES:
        raise FeedValidationError(f"invalid tidal phase filter: {phase}")
    filtered = [rec for rec in records if rec.tidal_phase == normalized]
    return canonicalize_records(filtered)


def slice_by_shard(
    records: Iterable[TurbineTelemetryRecord],
) -> dict[str, tuple[TurbineTelemetryRecord, ...]]:
    """Group records by shard_id with deterministic canonical ordering inside each shard."""
    buckets: dict[str, list[TurbineTelemetryRecord]] = defaultdict(list)
    for rec in records:
        buckets[rec.shard_id].append(rec)
    return {shard: canonicalize_records(items) for shard, items in sorted(buckets.items())}


def ingest_telemetry_batch(
    records: Iterable[TurbineTelemetryRecord | Mapping[str, Any]],
    *,
    cutoff_ts_ms: int | None = None,
    allowed_phases: frozenset[str] | None = None,
) -> FeedIntakeReport:
    """Parse raw telemetry items, enforce causal time window, and slice by shard and phase."""
    accepted: list[TurbineTelemetryRecord] = []
    future_quarantined: list[TurbineTelemetryRecord] = []
    malformed: list[dict[str, Any]] = []
    phase_counts: dict[str, int] = {"ebb": 0, "flood": 0, "slack": 0}

    phase_filter = allowed_phases if allowed_phases is not None else VALID_TIDAL_PHASES

    for idx, item in enumerate(records):
        try:
            parsed = parse_telemetry_record(item)
        except FeedValidationError as exc:
            malformed.append({"index": idx, "reason": str(exc)})
            continue

        if parsed.tidal_phase not in phase_filter:
            malformed.append({"index": idx, "reason": f"phase excluded: {parsed.tidal_phase}"})
            continue

        if cutoff_ts_ms is not None and parsed.ts_ms > cutoff_ts_ms:
            future_quarantined.append(parsed)
            continue

        accepted.append(parsed)
        phase_counts[parsed.tidal_phase] = phase_counts.get(parsed.tidal_phase, 0) + 1

    canon_accepted = canonicalize_records(accepted)
    canon_future = canonicalize_records(future_quarantined)
    shards = slice_by_shard(canon_accepted)
    return FeedIntakeReport(
        accepted=canon_accepted,
        future_quarantined=canon_future,
        malformed_rejected=tuple(malformed),
        cutoff_ts_ms=cutoff_ts_ms,
        phase_counts=phase_counts,
        shard_slices=shards,
    )


def build_synthetic_tidal_stream(
    count: int,
    *,
    rule_seed: int = 17,
    base_ts_ms: int = 1733700000000,
    include_slack: bool = True,
    include_future_leak: bool = False,
) -> list[TurbineTelemetryRecord]:
    """Generate deterministic bidirectional tidal turbine telemetry records for testing and probes."""
    if count < 0:
        raise FeedValidationError("count must be non-negative")
    items: list[TurbineTelemetryRecord] = []
    units = ("BULB-01", "BULB-02", "BULB-03", "BULB-04")
    for idx in range(count):
        unit = units[(idx + rule_seed) % len(units)]
        cycle_pos = idx % 10
        if include_slack and cycle_pos in (4, 9):
            phase = "slack"
            status = "slack" if cycle_pos == 4 else "padding"
            head_up = 4.20 + 0.03 * ((idx + rule_seed) % 5)
            head_dn = 4.05 if status == "slack" else head_up
            gate = 2.0 if status == "slack" else 0.0
            rpm = 0.0
            power = 0.0
            weight = 1.0 if status == "slack" else 0.0
        elif cycle_pos < 4:
            phase = "ebb"
            status = "active"
            delta_h = 2.8 + 0.25 * ((idx + rule_seed) % 6)
            head_dn = 2.10 + 0.04 * (idx % 4)
            head_up = head_dn + delta_h
            gate = 64.0 + 3.0 * (idx % 7)
            rpm = 72.0 + 1.5 * (idx % 5)
            power = round(3.8 * delta_h + 0.06 * gate - 0.12 * (idx % 3), 6)
            weight = 1.0 + 0.25 * (idx % 3)
        else:
            phase = "flood"
            status = "active"
            delta_h = 2.4 + 0.22 * ((idx + rule_seed) % 6)
            head_up = 2.25 + 0.05 * (idx % 4)
            head_dn = head_up + delta_h
            gate = 58.0 + 3.5 * (idx % 6)
            rpm = 68.0 + 1.4 * (idx % 5)
            power = round(3.4 * delta_h + 0.05 * gate - 0.10 * (idx % 3), 6)
            weight = 1.0 + 0.20 * (idx % 4)

        ts_offset = idx * 1000
        if include_future_leak and idx == count - 1:
            ts_offset += 600_000

        shard_bucket = idx // max(1, min(16, count // 3 or 1))
        cavitation = 0.22 + 0.03 * ((idx + rule_seed) % 7)
        items.append(
            TurbineTelemetryRecord(
                unit_id=unit,
                ts_ms=base_ts_ms + ts_offset,
                record_seq=idx,
                shard_id=f"{phase}-shard-{shard_bucket:02d}",
                tidal_phase=phase,
                head_upstream_m=round(head_up, 6),
                head_downstream_m=round(head_dn, 6),
                blade_pitch_deg=round(12.0 + 1.5 * (idx % 8), 4),
                gate_opening_pct=round(gate, 4),
                runner_rpm=round(rpm, 4),
                power_mw=power,
                cavitation_index=round(cavitation, 4),
                unit_weight=weight,
                status=status,
            )
        )
    return items
