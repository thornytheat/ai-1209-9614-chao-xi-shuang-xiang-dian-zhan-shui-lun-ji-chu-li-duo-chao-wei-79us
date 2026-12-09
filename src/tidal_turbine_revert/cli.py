from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from tidal_turbine_revert.coordinator import TidalStationCoordinator
from tidal_turbine_revert.http_api import create_http_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tidal-turbine-revert",
        description="Bidirectional tidal turbine output reduction and rule rollback CLI",
    )
    parser.add_argument(
        "--db-path",
        default=os.environ.get("TIDAL_DB_PATH", ":memory:"),
        help="SQLite WAL ledger file path (defaults to :memory:)",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Optional path to defaults.json",
    )

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="Run bidirectional tidal workflow and rollback parity demo")

    bench_parser = sub.add_parser("bench", help="Run linear scaling and parity benchmark probe")
    bench_parser.add_argument("--items", type=int, default=400, help="Synthetic telemetry record count")

    sub.add_parser("fault-replay", help="Replay cavitation fault, version rollback, and shard retraction")

    reconcile_parser = sub.add_parser(
        "reconcile",
        aliases=["repair", "reconcile-repair", "repair-replay", "replay-repair"],
        help="Run late-retraction/backfill re-verification with scope decision, alert correction and evidence",
    )
    reconcile_parser.add_argument("--seed", type=int, default=19, help="Scenario seed")
    reconcile_parser.add_argument(
        "--deadline-ms", type=float, default=None, help="Override repair time budget in milliseconds",
    )
    reconcile_parser.add_argument(
        "--max-peak-kib", type=float, default=None, help="Override repair memory peak cap in KiB",
    )

    fuzz_parser = sub.add_parser(
        "fuzz", help="Adversarial deterministic retract/backfill/rerun reconciliation fuzz",
    )
    fuzz_parser.add_argument("--rounds", type=int, default=12, help="Fuzz rounds")
    fuzz_parser.add_argument("--seed", type=int, default=20261209, help="Deterministic fuzz seed")
    fuzz_parser.add_argument("--items", type=int, default=12, help="Records per shard")

    serve_parser = sub.add_parser("serve", aliases=["run"], help="Start standard-library ThreadingHTTPServer")
    serve_parser.add_argument("--host", default="0.0.0.0", help="Bind host")
    serve_parser.add_argument("--port", type=int, default=8000, help="Bind port")
    return parser


_COMMAND_ALIASES = {
    "repair": "reconcile",
    "reconcile-repair": "reconcile",
    "repair-replay": "reconcile",
    "replay-repair": "reconcile",
    "run": "serve",
}
_ISOLATED_PROBES = ("demo", "fault-replay", "reconcile", "fuzz")


def _apply_repair_cli_limits(coordinator: TidalStationCoordinator, args: argparse.Namespace) -> None:
    overrides: dict[str, float] = {}
    deadline = getattr(args, "deadline_ms", None)
    peak = getattr(args, "max_peak_kib", None)
    if deadline is not None:
        overrides["deadline_ms"] = deadline
    if peak is not None:
        overrides["max_peak_kib"] = peak
    if overrides:
        coordinator._repair_limits = coordinator._repair_limits.overrides(**overrides)  # noqa: SLF001
        coordinator._reconciler._limits = coordinator._repair_limits  # noqa: SLF001


def _run_isolated_probe(command: str, coordinator: TidalStationCoordinator, args: argparse.Namespace) -> int:
    if command == "demo":
        result = coordinator.run_demo_workflow()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["parity"]["passed"] and result["rollback_isolation"]["passed"] else 1

    if command == "fault-replay":
        result = coordinator.run_fault_replay()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["passed"] else 1

    if command == "reconcile":
        _apply_repair_cli_limits(coordinator, args)
        result = coordinator.run_repair_demo_workflow()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["passed"] else 1

    if command == "fuzz":
        if args.rounds <= 0 or args.items <= 0:
            print(json.dumps({"error": "--rounds and --items must be positive"}))
            return 2
        result = coordinator.run_repair_fuzz(rounds=args.rounds, seed=args.seed, items_per_shard=args.items)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["passed"] else 1

    return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    raw_argv = list(argv) if argv is not None else sys.argv[1:]
    args = parser.parse_args(raw_argv)
    args.command = _COMMAND_ALIASES.get(args.command, args.command)
    explicit_db = any(tok == "--db-path" or tok.startswith("--db-path=") for tok in raw_argv)

    # Self-contained probes get a fresh file-backed WAL in a temp directory unless the caller
    # explicitly points at a database, so repeated invocations never collide on fixed versions.
    if args.command in _ISOLATED_PROBES and not explicit_db:
        with tempfile.TemporaryDirectory() as tmp_dir:
            iso_coord = TidalStationCoordinator.from_defaults(
                db_path=str(Path(tmp_dir) / "cli_wal.sqlite3"),
                config_path=args.config,
            )
            try:
                return _run_isolated_probe(args.command, iso_coord, args)
            finally:
                iso_coord.close()

    coordinator = TidalStationCoordinator.from_defaults(
        db_path=args.db_path,
        config_path=args.config,
    )
    try:
        if args.command in _ISOLATED_PROBES:
            return _run_isolated_probe(args.command, coordinator, args)

        if args.command == "bench":
            if args.items <= 0:
                print(json.dumps({"error": "--items must be positive"}))
                return 2
            result = coordinator.run_bench(items=args.items)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["parity_ok"] else 1

        if args.command == "serve":
            server = create_http_server(args.host, args.port, coordinator)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
            return 0
    finally:
        coordinator.close()
    return 1


if __name__ == "__main__":
    sys.exit(main())
