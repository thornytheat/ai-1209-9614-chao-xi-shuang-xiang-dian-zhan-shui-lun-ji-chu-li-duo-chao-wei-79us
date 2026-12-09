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

    serve_parser = sub.add_parser("serve", help="Start standard-library ThreadingHTTPServer")
    serve_parser.add_argument("--host", default="0.0.0.0", help="Bind host")
    serve_parser.add_argument("--port", type=int, default=8000, help="Bind port")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    raw_argv = list(argv) if argv is not None else sys.argv[1:]
    args = parser.parse_args(raw_argv)
    explicit_db = any(tok == "--db-path" or tok.startswith("--db-path=") for tok in raw_argv)
    if args.command in ("demo", "fault-replay") and not explicit_db:
        with tempfile.TemporaryDirectory() as tmp_dir:
            iso_coord = TidalStationCoordinator.from_defaults(
                db_path=str(Path(tmp_dir) / "cli_wal.sqlite3"),
                config_path=args.config,
            )
            try:
                if args.command == "demo":
                    result = iso_coord.run_demo_workflow()
                    print(json.dumps(result, ensure_ascii=False, indent=2))
                    return 0 if result["parity"]["passed"] and result["rollback_isolation"]["passed"] else 1
                result = iso_coord.run_fault_replay()
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return 0 if result["passed"] else 1
            finally:
                iso_coord.close()
    coordinator = TidalStationCoordinator.from_defaults(
        db_path=args.db_path,
        config_path=args.config,
    )
    try:
        if args.command == "demo":
            result = coordinator.run_demo_workflow()
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["parity"]["passed"] and result["rollback_isolation"]["passed"] else 1

        if args.command == "bench":
            if args.items <= 0:
                print(json.dumps({"error": "--items must be positive"}))
                return 2
            result = coordinator.run_bench(items=args.items)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["parity_ok"] else 1

        if args.command == "fault-replay":
            result = coordinator.run_fault_replay()
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["passed"] else 1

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
