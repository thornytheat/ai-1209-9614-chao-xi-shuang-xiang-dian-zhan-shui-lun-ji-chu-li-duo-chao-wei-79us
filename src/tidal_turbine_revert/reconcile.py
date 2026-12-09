"""Alias module for :mod:`tidal_turbine_revert.reconciliation`.

The canonical repair/reconciliation package is ``reconciliation``; this thin module lets
callers import the same public engine and planning helpers via the singular ``reconcile``
name (e.g. ``from tidal_turbine_revert.reconcile import ReconciliationEngine``).
"""

from __future__ import annotations

from .reconciliation import (
    AffectedScope,
    AlertRecord,
    RepairLimitExceeded,
    RepairLimits,
    RepairPlan,
    ReconciliationEngine,
    build_affected_scope,
    plan_repair_granularity,
    reconcile_alert_ledger,
)
from .reconciliation.engine import phase_reduction_meta

__all__ = [
    "ReconciliationEngine",
    "RepairLimits",
    "RepairPlan",
    "AffectedScope",
    "AlertRecord",
    "RepairLimitExceeded",
    "build_affected_scope",
    "plan_repair_granularity",
    "reconcile_alert_ledger",
    "phase_reduction_meta",
]
