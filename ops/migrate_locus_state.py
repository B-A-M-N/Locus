#!/usr/bin/env python3
"""Inventory, snapshot, verify, apply, or restore Locus durable state.

Inventory input is an explicit JSON list of ``domain``, ``kind``, ``source``
and ``relative_path`` records. The tool never prints file contents or secret
values. Snapshot preparation uses SQLite backup for databases and requires
quiesced writers for opaque files. Apply and restore always create a new,
previously absent state root; neither overwrites an existing root.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.deployment.locking import deployment_execution_lock
from gateway.deployment.state_migration import (
    StateMigrationError,
    apply_state_snapshot,
    apply_state_to_destinations,
    build_destination_plan,
    discover_state_sources,
    inventory_state_sources,
    prepare_state_snapshot,
    restore_state_snapshot,
    verify_state_snapshot,
)


def _read_inventory(path: str) -> list[dict]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StateMigrationError("state inventory is unreadable") from exc
    if not isinstance(data, list):
        raise StateMigrationError("state inventory must be a JSON list")
    for item in data:
        if not isinstance(item, dict) or set(item) != {
                "domain", "kind", "source", "relative_path"}:
            raise StateMigrationError(
                "state inventory entries must contain only the four supported fields")
    return data


def _require_journal(path: str) -> Path:
    journal = Path(path)
    if journal.is_symlink() or not journal.is_file():
        raise StateMigrationError("an existing regular deployment journal is required")
    return journal


def _print_summary(operation: str, root: Path, manifest: dict) -> None:
    digest = hashlib.sha256(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    print(f"{operation}: verified {len(manifest['artifacts'])} state artifacts")
    print(f"state root: {root}")
    print(f"manifest digest: {digest}")


def _read_quiescence_receipt(path: str | None) -> dict | None:
    if not path:
        return None
    target = Path(path)
    if target.is_symlink() or not target.is_file():
        raise StateMigrationError("quiescence receipt must be an existing regular file")
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StateMigrationError("quiescence receipt is unreadable") from exc
    if not isinstance(data, dict):
        raise StateMigrationError("quiescence receipt must be a JSON object")
    return data


def _journal_sha256(journal: Path) -> str:
    return hashlib.sha256(journal.read_bytes()).hexdigest()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    inventory = commands.add_parser("inventory", help="validate source paths without reading values")
    source = inventory.add_mutually_exclusive_group(required=True)
    source.add_argument("--inventory", help="explicit JSON source list")
    source.add_argument("--discover", action="store_true",
                        help="discover existing sources through current path owners")
    inventory.add_argument("--config", default=None,
                           help="effective TOML config path for discovery")
    inventory.add_argument("--env-file", default=None,
                           help="effective EnvironmentFile for discovery (LOC-D11)")
    inventory.add_argument("--systemd-unit", default=None,
                           help="live systemd unit to inspect for effective bindings (LOC-D11)")
    inventory.add_argument("--systemd-scope", default="user",
                           choices=("user", "system"),
                           help="systemd manager scope for --systemd-unit")

    for name in ("prepare", "rehearse"):
        command = commands.add_parser(name, help="create and verify a fresh snapshot")
        command.add_argument("--inventory", required=True)
        command.add_argument("--snapshot", required=True)
        command.add_argument("--journal", required=True)
        command.add_argument("--writers-quiesced", action="store_true")
        command.add_argument("--quiescence-receipt", default=None,
                             help="verified transaction-bound writer quiescence receipt (LOC-D09)")
        command.add_argument("--require-quiescence-receipt", action="store_true",
                             help="refuse bare --writers-quiesced without a verified receipt")

    verify = commands.add_parser("verify", help="verify an existing snapshot")
    verify.add_argument("--snapshot", required=True)

    plan_dest = commands.add_parser(
        "plan-destinations",
        help="map verified snapshot artifacts to canonical service destinations (LOC-D08)",
    )
    plan_dest.add_argument("--snapshot", required=True)
    plan_dest.add_argument("--gateway-state-dir", default="/var/lib/locus-gateway")
    plan_dest.add_argument("--dashboard-state-dir", default="/var/lib/locus-dashboard")
    plan_dest.add_argument("--config-dir", default="/etc/locus")
    plan_dest.add_argument("--log-dir", default="/var/log/locus")
    plan_dest.add_argument("--ledger-path", default=None)
    plan_dest.add_argument("--client-key-store-path", default=None)

    apply_dest = commands.add_parser(
        "apply-destinations",
        help="publish verified snapshot artifacts to canonical service paths (LOC-D08)",
    )
    apply_dest.add_argument("--snapshot", required=True)
    apply_dest.add_argument("--journal", required=True)
    apply_dest.add_argument("--quiescence-receipt", default=None,
                            help="verified transaction-bound writer quiescence receipt")
    apply_dest.add_argument("--writers-quiesced", action="store_true")
    apply_dest.add_argument("--require-quiescence-receipt", action="store_true")
    apply_dest.add_argument("--gateway-state-dir", default="/var/lib/locus-gateway")
    apply_dest.add_argument("--dashboard-state-dir", default="/var/lib/locus-dashboard")
    apply_dest.add_argument("--config-dir", default="/etc/locus")
    apply_dest.add_argument("--log-dir", default="/var/log/locus")
    apply_dest.add_argument("--ledger-path", default=None)
    apply_dest.add_argument("--client-key-store-path", default=None)
    apply_dest.add_argument("--apply-ownership", action="store_true")

    for name in ("apply", "restore"):
        command = commands.add_parser(name, help="publish a new state root without overwrite")
        command.add_argument("--snapshot", required=True)
        command.add_argument("--destination", required=True)
        command.add_argument("--journal", required=True)
        command.add_argument("--writers-quiesced", action="store_true")
        command.add_argument("--quiescence-receipt", default=None)
        command.add_argument("--require-quiescence-receipt", action="store_true")
        command.add_argument("--owner", default=None, metavar="UID:GID",
                             help="numeric owner for the new state tree")
    return parser


def _parse_owner(value: str | None) -> tuple[int, int] | None:
    if value is None:
        return None
    parts = value.split(":")
    if (len(parts) != 2 or any(not part.isdecimal() for part in parts)):
        raise StateMigrationError("state owner must use numeric UID:GID form")
    uid, gid = (int(part, 10) for part in parts)
    return uid, gid


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "inventory":
            discovered_mode = bool(args.discover)
            discovered = (
                discover_state_sources(
                    config_path=args.config,
                    env_file=args.env_file,
                    systemd_unit=args.systemd_unit,
                    systemd_scope=args.systemd_scope,
                )
                if discovered_mode else
                _read_inventory(args.inventory)
            )
            rows = inventory_state_sources(discovered)
            if discovered_mode:
                # Discovery output is directly reusable by prepare/rehearse;
                # keep it in the accepted source-list schema.
                fields = ("domain", "kind", "source", "relative_path")
                rows = [{name: row[name] for name in fields} for row in rows]
            print(json.dumps(rows, sort_keys=True, separators=(",", ":")))
            return 0
        if args.command == "verify":
            root = Path(args.snapshot)
            manifest = verify_state_snapshot(root)
            _print_summary("verified", root, manifest)
            return 0
        if args.command == "plan-destinations":
            root = Path(args.snapshot)
            manifest = verify_state_snapshot(root)
            plan = build_destination_plan(
                manifest,
                gateway_state_dir=args.gateway_state_dir,
                dashboard_state_dir=args.dashboard_state_dir,
                config_dir=args.config_dir,
                log_dir=args.log_dir,
                ledger_path=args.ledger_path,
                client_key_store_path=args.client_key_store_path,
            )
            print(json.dumps(plan, sort_keys=True, separators=(",", ":")))
            return 0

        journal = _require_journal(args.journal)
        journal_hash = _journal_sha256(journal)
        quiescence_receipt = _read_quiescence_receipt(
            getattr(args, "quiescence_receipt", None))
        require_receipt = bool(getattr(args, "require_quiescence_receipt", False))
        with deployment_execution_lock(journal):
            if args.command in {"prepare", "rehearse"}:
                root = Path(args.snapshot)
                manifest = prepare_state_snapshot(
                    _read_inventory(args.inventory), root,
                    writers_quiesced=bool(args.writers_quiesced),
                    quiescence_receipt=quiescence_receipt,
                    require_quiescence_receipt=require_receipt,
                    expected_journal_sha256=journal_hash,
                )
                _print_summary(args.command, root, manifest)
                return 0
            if args.command == "apply-destinations":
                snapshot = Path(args.snapshot)
                manifest = verify_state_snapshot(snapshot)
                plan = build_destination_plan(
                    manifest,
                    gateway_state_dir=args.gateway_state_dir,
                    dashboard_state_dir=args.dashboard_state_dir,
                    config_dir=args.config_dir,
                    log_dir=args.log_dir,
                    ledger_path=args.ledger_path,
                    client_key_store_path=args.client_key_store_path,
                )
                receipt = apply_state_to_destinations(
                    snapshot,
                    plan,
                    writers_quiesced=bool(args.writers_quiesced),
                    quiescence_receipt=quiescence_receipt,
                    require_quiescence_receipt=require_receipt,
                    expected_journal_sha256=journal_hash,
                    apply_ownership=bool(args.apply_ownership),
                )
                print(json.dumps(receipt, sort_keys=True, separators=(",", ":")))
                return 0
            snapshot = Path(args.snapshot)
            destination = Path(args.destination)
            owner = _parse_owner(getattr(args, "owner", None))
            if args.command == "apply":
                root = apply_state_snapshot(
                    snapshot, destination,
                    writers_quiesced=bool(args.writers_quiesced),
                    quiescence_receipt=quiescence_receipt,
                    require_quiescence_receipt=require_receipt,
                    expected_journal_sha256=journal_hash,
                    owner=owner)
            else:
                root = restore_state_snapshot(
                    snapshot, destination,
                    writers_quiesced=bool(args.writers_quiesced),
                    quiescence_receipt=quiescence_receipt,
                    require_quiescence_receipt=require_receipt,
                    expected_journal_sha256=journal_hash,
                    owner=owner)
            manifest = verify_state_snapshot(root)
            _print_summary(args.command, root, manifest)
            return 0
    except (StateMigrationError, OSError, ValueError) as exc:
        print(f"state migration {args.command} refused: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
