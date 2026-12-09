"""Compatibility alias module for the reconciliation / repair subsystem.

The canonical implementation lives in :mod:`tidal_turbine_revert.reconciliation`; this
module re-exports its public surface so callers using a ``repair`` naming can import
``tidal_turbine_revert.repair`` directly.
"""

from __future__ import annotations

from .reconciliation import (
    AffectedScope,
    AlertCorrection,
    AlertRecord,
    GranularityCandidate,
    ReconciliationEngine,
    RepairLimitExceeded,
    RepairLimits,
    RepairPlan,
    ScopeEdge,
    ShardNode,
    build_affected_scope,
    plan_repair_granularity,
    reconcile_alert_ledger,
)
from .reconciliation.engine import phase_reduction_meta
from .reconciliation.workflow import run_repair_demo_workflow, run_repair_fuzz

__all__ = [
    "ReconciliationEngine",
    "RepairLimits",
    "RepairPlan",
    "AffectedScope",
    "ScopeEdge",
    "ShardNode",
    "GranularityCandidate",
    "AlertRecord",
    "AlertCorrection",
    "RepairLimitExceeded",
    "build_affected_scope",
    "plan_repair_granularity",
    "reconcile_alert_ledger",
    "phase_reduction_meta",
    "run_repair_demo_workflow",
    "run_repair_fuzz",
]
