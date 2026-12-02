"""Command-line entry point for simulation and webhook service."""

import argparse
import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Literal, get_args

import httpx
import uvicorn
import yaml

from b24_stage_arbiter.app import create_app, judge_from_env
from b24_stage_arbiter.arbiter import Arbiter
from b24_stage_arbiter.contracts import ArbiterVerdict, SimulationInput, VerdictKind
from b24_stage_arbiter.offline import ReplayOverrides, inspect_audit, replay_snapshot
from b24_stage_arbiter.policies import load_policies, load_policy
from b24_stage_arbiter.snapshots import export
from b24_stage_arbiter.storage import Storage


async def _simulate_llm(
    arbiter: Arbiter, simulation: SimulationInput
) -> ArbiterVerdict:
    async with httpx.AsyncClient() as client:
        return await arbiter.simulate(
            simulation.event, simulation.context, judge_from_env(client, "llm")
        )


async def _replay(args: argparse.Namespace, db: Path) -> dict[str, Any]:
    policy = load_policy(args.policy)
    overrides = (
        ReplayOverrides.model_validate_json(args.overrides.read_text("utf-8"))
        if args.overrides is not None
        else ReplayOverrides()
    )
    mode: Literal["mock", "llm"] = args.judge
    async with httpx.AsyncClient() as client:
        return await replay_snapshot(
            args.snapshots, Storage(db), policy, judge_from_env(client, mode), overrides
        )


def main(argv: list[str] | None = None) -> int:
    """Parse CLI arguments and print a structured result."""
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init-db")
    init.add_argument("--db", required=True, type=Path)
    validate = commands.add_parser("validate-policies")
    simulate = commands.add_parser("simulate-event")
    simulate.add_argument("input", type=Path)
    simulate.add_argument("--db", required=True, type=Path)
    simulate.add_argument("--judge", choices=("mock", "llm"), default="mock")
    capture = commands.add_parser("capture-snapshot")
    capture.add_argument("--db", required=True, type=Path)
    capture.add_argument("--deal-id", required=True, type=int)
    capture.add_argument("--audit-deal-id", type=int, action="append", default=[])
    replay = commands.add_parser("replay-snapshot")
    replay.add_argument(
        "snapshots", nargs="?", type=Path, default=Path("fixtures/live_snapshots")
    )
    replay.add_argument(
        "--policy", type=Path, default=Path("policies/demo_stage_gate.yaml")
    )
    replay.add_argument("--judge", choices=("mock", "llm"), default="mock")
    replay.add_argument("--db", type=Path)
    replay.add_argument("--overrides", type=Path, help="JSON replay overrides")
    inspect = commands.add_parser("inspect-audit")
    inspect.add_argument("--db", type=Path, required=True)
    inspect.add_argument("--limit", type=int, default=20)
    inspect.add_argument("--deal-id", type=int)
    inspect.add_argument("--verdict", choices=get_args(VerdictKind))
    serve = commands.add_parser("serve")
    serve.add_argument("--db", required=True, type=Path)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", default=8000, type=int)
    serve.add_argument("--judge", choices=("mock", "llm"), default="llm")
    for command in (validate, simulate, serve):
        command.add_argument("--policies", type=Path, default=Path("policies"))
    args = parser.parse_args(argv)
    try:
        if args.command == "replay-snapshot":
            if args.db is None:
                with TemporaryDirectory(prefix="b24-replay-") as temp:
                    report = asyncio.run(_replay(args, Path(temp) / "replay.db"))
            else:
                report = asyncio.run(_replay(args, args.db))
            print(json.dumps(report))
            return 0
        if args.command == "inspect-audit":
            report = inspect_audit(
                Storage(args.db),
                limit=args.limit,
                deal_id=args.deal_id,
                verdict=args.verdict,
            )
            print(json.dumps(report))
            return 0
        if args.command == "capture-snapshot":
            export(
                Path(".env.live_snapshots") / str(args.deal_id),
                Path("fixtures/live_snapshots"),
                args.db,
                [args.deal_id, *args.audit_deal_id],
            )
            return 0
        if args.command == "init-db":
            Storage(args.db).initialize()
            print(json.dumps({"journal_mode": "wal", "status": "initialized"}))
            return 0
        if args.command == "serve":
            app = create_app(args.db, args.policies, judge_mode=args.judge)
            uvicorn.run(app, host=args.host, port=args.port, workers=1)
            return 0
        policies = load_policies(args.policies)
        if args.command == "validate-policies":
            print(json.dumps({"validated_policies": len(policies)}))
            return 0
        simulation = SimulationInput.model_validate_json(args.input.read_text("utf-8"))
        storage = Storage(args.db)
        arbiter = Arbiter(storage, policies)
        storage.initialize()
        result = (
            asyncio.run(_simulate_llm(arbiter, simulation))
            if args.judge == "llm"
            else arbiter.process(simulation.event, simulation.context)
        )
        print(
            json.dumps(
                {
                    "event_id": simulation.event.event_id,
                    **result.model_dump(mode="json"),
                }
            )
        )
        return 0
    except (OSError, ValueError, RuntimeError, sqlite3.Error, yaml.YAMLError) as exc:
        message = (
            str(exc) if not isinstance(exc, yaml.YAMLError) else "Invalid YAML syntax"
        )
        print(json.dumps({"error": message}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
