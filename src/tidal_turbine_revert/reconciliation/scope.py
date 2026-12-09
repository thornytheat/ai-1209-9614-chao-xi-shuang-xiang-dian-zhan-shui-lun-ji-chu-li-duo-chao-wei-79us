"""Affected-scope judgement and repair-granularity planning.

The scheduler pushes for the smallest possible repair window.  A shard-only repair is
unsafe for tidal data: neighbouring shards of the same tide segment share the same
flood/ebb hydraulic run and upstream/downstream head regime, so recomputing only the
changed shard leaves the segment's power/weight/alarm conclusions diverging.

This module builds a deterministic closure over shard nodes using three auditable edges:

* ``label_family``      - shard labels sharing a phase + segment family (``ebb-s1``/``ebb-s2``);
* ``time_contiguity``  - same-phase nodes whose time bounds form a contiguous tide run;
* ``commit_mapping``   - an outer commit shard and the record-level shard labels it folded.

The selected repair granularity is the narrowest level that still contains the whole
segment closure and fits the measured cost model / production budgets.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Iterable, Mapping, Sequence

from .contracts import (
    GRANULARITY_LEVELS,
    AffectedScope,
    GranularityCandidate,
    RepairLimits,
    RepairPlan,
    SCOPE_PHASE,
    SCOPE_SEGMENT,
    SCOPE_SHARD,
    SCOPE_STATION,
    ScopeEdge,
    ShardNode,
)

_PHASE_PREFIX_RE = re.compile(r"^(?P<phase>ebb|flood|slack)(?:[-_].*)?$", re.IGNORECASE)
_ORDINAL_TOKEN_RE = re.compile(r"^(?P<root>[a-z]*?)[-_]?0*(?P<num>\d+)$")
_BARE_NUMBER_RE = re.compile(r"^(?:[-_]?0*(?P<num>\d+))$")
_PHASE_RANK = {"ebb": 0, "flood": 1, "slack": 2, "all": 3, "unknown": 4}


def parse_label_phase(shard_id: str) -> str | None:
    """Extract a tidal phase embedded in a shard label such as ``ebb-s1``."""
    head = str(shard_id or "").strip().lower()
    match = _PHASE_PREFIX_RE.match(head)
    if match:
        return match.group("phase")
    return None


def label_family(shard_id: str) -> tuple[str | None, str]:
    """Return ``(phase, family_key)`` where trailing slice/segment ordinals are normalized away.

    Examples: ``ebb-s1`` -> ``('ebb', 'ebb-s')``; ``ebb-shard-00`` -> ``('ebb', 'ebb-shard')``;
    ``replay-a`` -> ``(None, 'replay-a')``.
    """
    raw = str(shard_id or "").strip()
    if not raw:
        return None, ""
    lowered = raw.lower()
    phase = parse_label_phase(lowered)
    tokens = re.split(r"[-_]", lowered)
    if len(tokens) >= 2:
        last = tokens[-1]
        ordinal = _ORDINAL_TOKEN_RE.match(last)
        if ordinal is not None and (ordinal.group("root") or last[:1].isalpha() or True):
            # Strip a trailing numeric ordinal, keeping any alphabetic root (s / seg / shard ...).
            kept = tokens[:-1]
            root = ordinal.group("root")
            if root:
                kept.append(root)
            family = "-".join(kept)
            return phase, family
        bare = _BARE_NUMBER_RE.match(last)
        if bare is not None:
            return phase, "-".join(tokens[:-1])
    return phase, lowered


class _UnionFind:
    __slots__ = ("parent",)

    def __init__(self, items: Iterable[str]) -> None:
        self.parent = {item: item for item in items}

    def find(self, item: str) -> str:
        root = item
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[item] != item:
            nxt = self.parent[item]
            self.parent[item] = root
            item = nxt
        return root

    def union(self, left: str, right: str) -> bool:
        if left not in self.parent:
            self.parent[left] = left
        if right not in self.parent:
            self.parent[right] = right
        rl, rr = self.find(left), self.find(right)
        if rl == rr:
            return False
        # Deterministic root: lexicographically smallest id keeps evidence stable.
        if rl < rr:
            self.parent[rr] = rl
        else:
            self.parent[rl] = rr
        return True


@dataclass(frozen=True, slots=True)
class ScopeInput:
    """Raw observations fed into the scope judgement."""

    trigger_type: str
    trigger_refs: Sequence[str]
    nodes: Sequence[ShardNode]
    extra_edges: Sequence[tuple[str, str, str]] = ()
    scope_mode: str = "auto"


def merge_nodes(nodes: Sequence[ShardNode]) -> dict[str, ShardNode]:
    merged: dict[str, ShardNode] = {}
    for node in nodes:
        existing = merged.get(node.shard_id)
        if existing is None:
            merged[node.shard_id] = node
            continue
        phases = tuple(sorted(set(existing.phases) | set(node.phases), key=lambda p: _PHASE_RANK.get(p, 9)))
        units = tuple(sorted(set(existing.unit_ids) | set(node.unit_ids)))
        commits = tuple(sorted(set(existing.commit_ids) | set(node.commit_ids)))
        inner = tuple(sorted(set(existing.inner_shard_ids) | set(node.inner_shard_ids)))
        sources = tuple(sorted(set(existing.sources) | set(node.sources)))
        ts_min = existing.ts_min if existing.ts_min is not None else node.ts_min
        ts_max = existing.ts_max if existing.ts_max is not None else node.ts_max
        if existing.ts_min is not None and node.ts_min is not None:
            ts_min = min(existing.ts_min, node.ts_min)
        if existing.ts_max is not None and node.ts_max is not None:
            ts_max = max(existing.ts_max, node.ts_max)
        merged[node.shard_id] = ShardNode(
            shard_id=node.shard_id, phases=phases, ts_min=ts_min, ts_max=ts_max,
            unit_ids=units, record_count=max(existing.record_count, node.record_count),
            commit_ids=commits, inner_shard_ids=inner, sources=sources,
        )
    return merged


def _time_compatible(left: ShardNode, right: ShardNode, gap_ms: int) -> bool:
    """Whether two shard time ranges belong to one contiguous tide run.

    Nodes without time bounds are considered compatible (the label family is the only signal).
    """
    if left.ts_min is None or left.ts_max is None or right.ts_min is None or right.ts_max is None:
        return True
    interval_gap = max(0, max(left.ts_min, right.ts_min) - min(left.ts_max, right.ts_max))
    return interval_gap <= max(0, int(gap_ms))


def build_affected_scope(scope_input: ScopeInput, limits: RepairLimits) -> AffectedScope:
    """Compute the deterministic affected closure for a repair trigger."""
    nodes_by_id = merge_nodes(scope_input.nodes)
    node_ids = sorted(nodes_by_id)
    uf = _UnionFind(node_ids)
    edges: dict[tuple[str, str], ScopeEdge] = {}
    reasons: set[str] = set()

    def add_edge(left: str, right: str, reason: str) -> None:
        if left not in nodes_by_id or right not in nodes_by_id or left == right:
            return
        key = tuple(sorted((left, right)))
        if key not in edges:
            edges[key] = ScopeEdge(key[0], key[1], reason)
        uf.union(left, right)
        reasons.add(reason)

    # 1. Label-family edges (same phase + segment family).
    family_buckets: dict[tuple[str | None, str], list[str]] = {}
    for node_id in node_ids:
        node = nodes_by_id[node_id]
        phase_hint = node.phases[0] if len(node.phases) == 1 else parse_label_phase(node_id)
        label_phase, family = label_family(node_id)
        phase_key = phase_hint or label_phase
        if family:
            family_buckets.setdefault((phase_key, family), []).append(node_id)
    for (phase_key, family), members in family_buckets.items():
        if len(members) < 2:
            continue
        # Order the family along the timeline; a shared label alone cannot bridge distinct
        # tide cycles separated by more than the configured segment gap.
        ordered = sorted(
            members, key=lambda mid: (nodes_by_id[mid].ts_min is None,
                                      nodes_by_id[mid].ts_min or 0, mid),
        )
        for prev, nxt in zip(ordered, ordered[1:]):
            if _time_compatible(nodes_by_id[prev], nodes_by_id[nxt], limits.segment_gap_ms):
                add_edge(prev, nxt, "label_family")
        # Also tie same-family members that overlap/abut even if ordering skips a node.
        for anchor in ordered:
            for member in ordered:
                if member <= anchor:
                    continue
                if _time_compatible(nodes_by_id[anchor], nodes_by_id[member], limits.segment_gap_ms):
                    add_edge(anchor, member, "label_family")

    # 2. Time-contiguity edges within a phase (same continuous tide run).
    time_buckets: dict[str, list[ShardNode]] = {}
    for node_id in node_ids:
        node = nodes_by_id[node_id]
        phase_hint = node.phases[0] if len(node.phases) == 1 else (parse_label_phase(node_id) or "unknown")
        if node.ts_min is not None and node.ts_max is not None:
            time_buckets.setdefault(phase_hint, []).append(node)
    for phase, bucket in time_buckets.items():
        bucket.sort(key=lambda n: (n.ts_min if n.ts_min is not None else 0, n.shard_id))
        for prev, nxt in zip(bucket, bucket[1:]):
            if prev.ts_max is None or nxt.ts_min is None:
                continue
            if nxt.ts_min - prev.ts_max <= max(0, int(limits.segment_gap_ms)):
                add_edge(prev.shard_id, nxt.shard_id, "time_contiguity")

    # 3. Commit-mapping edges: outer commit shard <-> record-level labels it folded.
    for node in nodes_by_id.values():
        for inner in node.inner_shard_ids:
            add_edge(node.shard_id, inner, "commit_mapping")

    # 4. Caller-explicit closure edges.
    for left, right, reason in scope_input.extra_edges:
        add_edge(left, right, reason or "explicit_closure")

    trigger_refs = tuple(dict.fromkeys(str(ref) for ref in scope_input.trigger_refs if str(ref)))
    seed_ids: list[str] = []
    for ref in trigger_refs:
        if ref in nodes_by_id and ref not in seed_ids:
            seed_ids.append(ref)
        # A trigger may name an inner record label of a commit node; mapping edges handle it.

    scope_mode = (scope_input.scope_mode or "auto").lower()
    all_components = _components(uf, node_ids)

    if scope_mode == SCOPE_STATION:
        member_ids = set(node_ids)
        chosen_components = list(all_components.values())
        seed_components = []
        reasons.add("station_scope_requested")
    elif scope_mode == SCOPE_PHASE:
        seed_phases = _phases_for_refs(trigger_refs, nodes_by_id)
        member_ids = {
            nid for nid, node in nodes_by_id.items()
            if not seed_phases or any(p in seed_phases for p in node.phases)
            or (parse_label_phase(nid) in seed_phases)
        }
        chosen_components = [comp for comp in all_components.values() if comp & member_ids]
        member_ids = set().union(*chosen_components) if chosen_components else member_ids
        seed_components = [uf.find(s) for s in seed_ids]
        reasons.add("phase_scope_requested")
    else:
        seed_components = [uf.find(s) for s in seed_ids if s in uf.parent]
        chosen_components = [all_components[root] for root in dict.fromkeys(seed_components) if root in all_components]
        member_ids = set().union(*chosen_components) if chosen_components else set(seed_ids)
        if not seed_ids:
            # Unresolved trigger (e.g. a shard id with no topology yet): keep the ref as the sole seed.
            member_ids = set(trigger_refs)
            seed_ids = list(trigger_refs)
            reasons.add("trigger_unresolved_shard_only")

    member_ids = {m for m in member_ids if m in nodes_by_id}
    ordered_members = tuple(sorted(member_ids))

    # Segment keys: one stable key per connected component inside the closure.
    segment_keys: list[str] = []
    for comp in chosen_components:
        comp_nodes = [nodes_by_id[nid] for nid in sorted(comp)]
        phases = sorted({p for n in comp_nodes for p in n.phases} | {
            p for nid in comp if (p := parse_label_phase(nid))
        }, key=lambda p: _PHASE_RANK.get(p, 9))
        phase_tag = phases[0] if phases else "tide"
        anchor = min(sorted(comp))
        segment_keys.append(f"{phase_tag}:segment:{anchor}")
    segment_keys = tuple(dict.fromkeys(segment_keys))

    closure_nodes = tuple(nodes_by_id[nid] for nid in ordered_members)
    closure_edges = tuple(
        edge for key, edge in sorted(edges.items())
        if key[0] in member_ids and key[1] in member_ids
    )
    phase_set = tuple(sorted({p for n in closure_nodes for p in n.phases}
                              | {p for nid in ordered_members if (p := parse_label_phase(nid))},
                              key=lambda p: _PHASE_RANK.get(p, 9)))
    unit_ids = tuple(sorted({u for n in closure_nodes for u in n.unit_ids}))
    ts_values = [ts for n in closure_nodes for ts in (n.ts_min, n.ts_max) if ts is not None]
    segment_coupled = any(e.reason in {"label_family", "time_contiguity", "commit_mapping"} for e in closure_edges) \
        or len(ordered_members) > 1

    if segment_coupled:
        reasons.add("segment_closure_expanded")
    reasons.add("minimum_granularity_segment" if segment_coupled else "shard_isolated")

    return AffectedScope(
        trigger_type=scope_input.trigger_type,
        trigger_refs=trigger_refs,
        seed_shard_ids=tuple(seed_ids),
        segment_keys=segment_keys,
        shard_ids=ordered_members,
        nodes=closure_nodes,
        edges=closure_edges,
        phase_set=phase_set,
        unit_ids=unit_ids,
        ts_min=min(ts_values) if ts_values else None,
        ts_max=max(ts_values) if ts_values else None,
        closure_reasons=tuple(sorted(reasons)),
        segment_coupled=segment_coupled,
    )


def _components(uf: _UnionFind, node_ids: Sequence[str]) -> dict[str, set[str]]:
    components: dict[str, set[str]] = {}
    for node_id in node_ids:
        root = uf.find(node_id)
        components.setdefault(root, set()).add(node_id)
    return components


def _phases_for_refs(refs: Sequence[str], nodes_by_id: Mapping[str, ShardNode]) -> set[str]:
    phases: set[str] = set()
    for ref in refs:
        node = nodes_by_id.get(ref)
        if node is not None:
            phases.update(node.phases)
        parsed = parse_label_phase(ref)
        if parsed:
            phases.add(parsed)
    return phases


def _level_members(level: str, scope: AffectedScope, all_nodes: Mapping[str, ShardNode]) -> set[str]:
    if level == SCOPE_SHARD:
        return set(scope.seed_shard_ids) | {
            inner for sid in scope.seed_shard_ids
            for inner in (all_nodes.get(sid).inner_shard_ids if sid in all_nodes else ())
        }
    if level == SCOPE_SEGMENT:
        return set(scope.shard_ids)
    if level == SCOPE_PHASE:
        return {
            nid for nid, node in all_nodes.items()
            if any(p in scope.phase_set for p in node.phases) or parse_label_phase(nid) in scope.phase_set
        }
    return set(all_nodes)


def plan_repair_granularity(
    scope: AffectedScope,
    *,
    all_nodes: Mapping[str, ShardNode],
    limits: RepairLimits,
    requested: str | None = None,
) -> RepairPlan:
    """Choose the repair granularity: never below the segment closure when the segment is coupled."""
    requested_level = (requested or "auto").lower()
    if requested_level not in GRANULARITY_LEVELS and requested_level != "auto":
        requested_level = "auto"

    candidates: list[GranularityCandidate] = []
    level_stats: dict[str, tuple[int, int]] = {}
    for level in GRANULARITY_LEVELS:
        members = _level_members(level, scope, all_nodes)
        shard_count = len(members)
        record_count = sum(int(all_nodes[nid].record_count) for nid in members if nid in all_nodes)
        # Ledger-only nodes may carry zero record_count; fall back to commit/phase counts via node metadata.
        if record_count == 0:
            record_count = sum(
                int(getattr(all_nodes[nid], "record_count", 0)) for nid in members if nid in all_nodes
            )
        est_ms, est_peak = limits.estimate(record_count, shard_count)
        candidates.append(GranularityCandidate(
            granularity=level, shard_count=shard_count, record_count=record_count,
            estimated_ms=est_ms, estimated_peak_kib=est_peak,
            fits_deadline=est_ms <= limits.deadline_ms,
            fits_memory=est_peak <= limits.max_peak_kib,
        ))
        level_stats[level] = (shard_count, record_count)

    segment_candidate = next(c for c in candidates if c.granularity == SCOPE_SEGMENT)
    if requested_level == SCOPE_STATION:
        selected = SCOPE_STATION
        reason = "caller_requested_station_full_recompute"
    elif requested_level == SCOPE_PHASE:
        selected = SCOPE_PHASE
        reason = "caller_requested_phase_scope"
    elif requested_level == SCOPE_SHARD:
        # The safety floor: a shard-only repair is refused while the segment closure is coupled.
        if scope.segment_coupled:
            selected = SCOPE_SEGMENT
            reason = (
                "shard_only_scope_rejected: same tide segment has coupled upstream/downstream "
                f"shards {sorted(set(scope.shard_ids) - set(scope.seed_shard_ids))[:6]}"
            )
        else:
            selected = SCOPE_SHARD
            reason = "seed_shard_is_segment_isolated"
    else:  # auto
        if scope.trigger_type in {"manual_reconcile", "version_rollback", "version_switch"}:
            selected = SCOPE_STATION
            reason = "lifecycle_trigger_requires_full_corpus_reverification"
        elif scope.segment_coupled:
            selected = SCOPE_SEGMENT
            reason = "auto_segment_closure_is_narrowest_safe_granularity"
        else:
            selected = SCOPE_SHARD
            reason = "auto_shard_scope_safe_for_isolated_shard"

    selected_candidate = next(c for c in candidates if c.granularity == selected)
    floor = SCOPE_SEGMENT if scope.segment_coupled else SCOPE_SHARD
    if not selected_candidate.fits_deadline or not selected_candidate.fits_memory:
        reason += "; budget_estimate_exceeded_actual_metering_will_verify"

    scope_record_count = segment_candidate.record_count if selected == SCOPE_SHARD else selected_candidate.record_count
    return RepairPlan(
        selected_granularity=selected,
        requested_granularity=requested_level,
        mandatory_floor=floor,
        selection_reason=reason,
        candidates=tuple(candidates),
        deadline_ms=limits.deadline_ms,
        max_peak_kib=limits.max_peak_kib,
        scope_shard_count=selected_candidate.shard_count,
        scope_record_count=scope_record_count,
    )
