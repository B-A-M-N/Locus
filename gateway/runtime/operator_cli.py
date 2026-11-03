"""Plain-language commands for operating a local Locus gateway."""

from __future__ import annotations

import argparse
from getpass import getpass
import json
import os
from pathlib import Path
import socket
import struct
import stat
import sys
from typing import Optional

from gateway.control.handlers import default_socket_path
from gateway.environment import gateway_env


def _status_key(socket_path: Optional[str] = None) -> str:
    value = (gateway_env("STATUS_API_KEY", "") or "").strip()
    if value:
        return value
    home = Path.home()
    locus_state = home / ".local" / "state" / "locus"
    legacy_state = home / ".fi-gateway"
    preferred = None
    if socket_path:
        socket_dir = Path(socket_path).parent
        if socket_dir == locus_state:
            preferred = locus_state
        elif socket_dir == legacy_state:
            preferred = legacy_state
    state_dirs = ([preferred] if preferred is not None else [])
    state_dirs.extend(directory for directory in (locus_state, legacy_state)
                       if directory != preferred)
    for directory in state_dirs:
        path = directory / "status_secret"
        try:
            if path.is_symlink():
                continue
            info = path.stat()
            if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) & 0o077:
                continue
            value = path.read_text(encoding="utf-8").strip()
            if value:
                return value
        except OSError:
            continue
    return ""


def _control_request(command: str, arguments: Optional[dict] = None, *,
                     expected_peer_pid: Optional[int] = None) -> dict:
    socket_path = default_socket_path()
    token = _status_key(socket_path)
    if not token:
        raise RuntimeError(
            "Locus operator access is not configured. Set LOCUS_STATUS_API_KEY "
            "or start Locus with its local status key."
        )
    request = json.dumps({
        "token": token,
        "command": command,
        "arguments": arguments or {},
    }, separators=(",", ":")).encode("utf-8") + b"\n"
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(5.0)
            client.connect(socket_path)
            if expected_peer_pid is not None:
                peer_option = getattr(socket, "SO_PEERCRED", None)
                if peer_option is None:
                    raise RuntimeError(
                        "Cannot verify the Locus control process identity on this platform.")
                credentials = client.getsockopt(
                    socket.SOL_SOCKET, peer_option, struct.calcsize("3i"))
                peer_pid, _peer_uid, _peer_gid = struct.unpack("3i", credentials)
                if peer_pid != expected_peer_pid:
                    raise RuntimeError(
                        "The Locus control socket belongs to a different process.")
            client.sendall(request)
            chunks = bytearray()
            while len(chunks) <= 65536:
                part = client.recv(min(4096, 65537 - len(chunks)))
                if not part:
                    break
                chunks.extend(part)
                try:
                    response = json.loads(chunks)
                    if isinstance(response, dict):
                        return response
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
    except (OSError, TimeoutError) as exc:
        raise RuntimeError(
            "Can't reach the Locus control service. Is Locus running?"
        ) from exc
    raise RuntimeError("Locus returned an invalid or oversized control response.")


def _require_ok(result: dict) -> dict:
    if result.get("ok") is not True:
        code = result.get("error", "request_failed")
        detail = result.get("detail", "")
        if code == "unsupported":
            raise RuntimeError("This Locus control action is not supported by the running version.")
        raise RuntimeError(f"Locus could not complete that action ({code})." +
                            (f" {detail}" if detail else ""))
    return result


def _print_status(result: dict, *, as_json: bool = False) -> None:
    if as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    receipt = result.get("deployment_receipt") or {}
    version = receipt.get("generation", receipt.get("version"))
    uptime = result.get("uptime_seconds")
    print("Locus is running" + (f" (up {int(uptime)} seconds)" if isinstance(uptime, (int, float)) else ""))
    if version is not None:
        print(f"Configuration: generation {version}")
    identity = result.get("client_identity") or {}
    for name, policy in sorted(
            (identity.get("environments") or {}).items()):
        mode = policy.get("mode", "unknown")
        count = policy.get("configured_credential_count")
        count_text = "unknown" if count is None else str(count)
        assurance = ("authenticated" if policy.get(
            "independently_authenticated") else "not independently authenticated")
        print(f"Caller identity ({name}): {mode}, {count_text} credentials, {assurance}")
    routes = result.get("controllers") or {}
    if not routes:
        print("No route status is available.")
    for name in sorted(routes):
        route = routes[name]
        state = "paused" if route.get("draining") else "ready"
        print(f"{name}: {state}, {route.get('active_upstream', 0)} active, "
              f"{route.get('queued', 0)} waiting")
    disabled = result.get("disabled_routes") or {}
    for name in sorted(disabled):
        print(f"{name}: disabled" + (f" ({disabled[name]})" if disabled[name] else ""))
    transport = result.get("upstream_transport_policy") or {}
    if transport.get("available") is not False:
        if transport.get("connection_reuse_enabled_globally"):
            print("Upstream connection reuse: enabled globally")
        else:
            providers = sorted(set(
                str(item) for item in
                transport.get("connection_reuse_providers", ()) or ()
                if str(item)))
            print("Upstream connection reuse: " +
                  (", ".join(providers) if providers else "off"))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="locus",
        description="Run and manage your local Locus gateway.",
        epilog=("Examples: locus start · locus status · locus dashboard · "
                "locus route pause jev"),
    )
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("start", help="start the gateway in this terminal")
    status = commands.add_parser("status", help="show whether the gateway and routes are ready")
    status.add_argument("--json", action="store_true", help="show the full status as JSON")
    commands.add_parser("dashboard", help="open the local operations dashboard")
    commands.add_parser("pause", help="stop accepting new requests while active work finishes")
    commands.add_parser("resume", help="accept new requests again")
    stop = commands.add_parser("stop", help="gracefully stop the gateway")
    stop.add_argument("--grace", type=float, default=30,
                      help="seconds to wait for active requests (default: 30)")
    route = commands.add_parser("route", help="pause or resume traffic to one route")
    route_action = route.add_subparsers(dest="route_action", required=True)
    for action in ("pause", "resume"):
        sub = route_action.add_parser(action, help=f"{action} a route")
        sub.add_argument("name", help="route name, for example jev or freeinference")
        if action == "pause":
            sub.add_argument("--reason", default="", help="optional operator note")
    admin = commands.add_parser("admin", help="manage local dashboard administrator access")
    admin_actions = admin.add_subparsers(dest="admin_action", required=True)
    admin_actions.add_parser("create", help="enroll the first dashboard administrator")
    admin_actions.add_parser("password", help="change the dashboard administrator password")
    return parser


def _admin_password_command(action: str) -> int:
    from gateway.dashboard_auth import AdminAccountStore, validate_username

    store = AdminAccountStore()
    if action == "create" and store.exists:
        raise RuntimeError("A dashboard administrator already exists.")
    if action == "password" and not store.exists:
        raise RuntimeError("No dashboard administrator exists. Run 'locus admin create'.")
    username = validate_username(input("Administrator username: ").strip())
    password = getpass("New administrator password: ")
    confirmation = getpass("Confirm password: ")
    if password != confirmation:
        raise RuntimeError("The passwords did not match; no change was made.")
    try:
        if action == "create":
            store.create(username, password)
            store.record_audit("admin_created", actor=username)
            print("Dashboard administrator created.")
        else:
            store.change_password(username, password)
            store.record_audit("password_changed", actor=username)
            print("Dashboard administrator password changed; existing sessions are invalidated.")
    except (OSError, ValueError, FileExistsError) as exc:
        raise RuntimeError(str(exc)) from exc
    finally:
        password = ""
        confirmation = ""
    return 0


def run_operator_cli(argv, *, start_gateway, start_dashboard) -> int:
    """Handle friendly commands; return None-like sentinel for legacy flags."""
    args = list(sys.argv[1:] if argv is None else argv)
    command_names = {"start", "status", "dashboard", "pause", "resume", "stop", "route", "admin"}
    if args and args[0] in ("help", "--help", "-h"):
        _build_parser().print_help()
        return 0
    if not args or args[0] not in command_names:
        return start_gateway(args)
    if args[0] == "start":
        # Let the established server parser handle all gateway flags so the
        # friendly alias does not fork or reinterpret its configuration API.
        return start_gateway(args[1:])
    parser = _build_parser()
    options = parser.parse_args(args)
    try:
        if options.command == "dashboard":
            return start_dashboard([])
        if options.command == "admin":
            return _admin_password_command(options.admin_action)
        if options.command == "status":
            _print_status(_require_ok(_control_request("status")), as_json=options.json)
            return 0
        if options.command in ("pause", "resume"):
            action = "drain" if options.command == "pause" else "undrain"
            _require_ok(_control_request(action))
            print("Locus is paused; active requests will finish." if action == "drain"
                  else "Locus is accepting requests again.")
            return 0
        if options.command == "stop":
            result = _require_ok(_control_request("stop", {"grace_seconds": options.grace}))
            if result.get("shutdown_complete"):
                print("Locus stopped cleanly.")
                return 0
            print("Locus began stopping, but some requests did not finish within the grace period.",
                  file=sys.stderr)
            return 1
        if options.command == "route":
            pause = options.route_action == "pause"
            action = "disable_route" if pause else "enable_route"
            arguments = {"environment": options.name}
            if pause:
                arguments["reason"] = options.reason
            _require_ok(_control_request(action, arguments))
            print(f"Route {options.name} is {'paused' if pause else 'resumed'}.")
            return 0
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    parser.error("unknown command")
