"""Plain-language commands for operating a local Locus gateway."""

from __future__ import annotations

import argparse
import errno
from getpass import getpass
import grp
import json
import math
import os
from pathlib import Path
import pwd
import socket
import struct
import stat
import sys
import time
import urllib.error
import urllib.request
import uuid
import webbrowser
from typing import Any, Optional

from gateway.control.handlers import default_socket_path, project_drain_state
from gateway.control.profile import (
    ControlTransport,
    DeploymentMode,
    OperatorConnectionProfile,
    OperatorDiscoveryContext,
    resolve_operator_connection_profile,
)
from gateway.environment import gateway_env
from gateway.state_paths import locus_state_paths, state_dir_is_configured


#: Commands that only READ state: a lost receipt for one of these is a
#: lost observation, never an unknown outcome with side effects.
_READ_ONLY_COMMANDS = frozenset({
    "status", "capacity_inspect", "credentials", "providers",
})


# The verification helpers (proving a mutation landed, and checking the
# release alignment) have their own owner: this module is the CLI.
from gateway.runtime.operator_verification import (
    controller_live_totals,
    dashboard_url,
    doctor_report,
    go_section_of,
    release_alignment,
    verify_dashboard,
    verify_go_drain,
    verify_python_drain,
)


def _status_key(socket_path: Optional[str] = None) -> str:
    value = (gateway_env("STATUS_API_KEY", "") or "").strip()
    if value:
        return value
    resolved_state = locus_state_paths().state_dir
    home = Path.home()
    locus_state = (resolved_state if state_dir_is_configured()
                   else home / ".local" / "state" / "locus")
    legacy_state = home / ".fi-gateway"
    preferred = None
    if socket_path:
        socket_dir = Path(socket_path).parent
        if socket_dir == locus_state:
            preferred = locus_state
        elif socket_dir == legacy_state:
            preferred = legacy_state
    state_dirs = ([preferred] if preferred is not None else [])
    available_dirs = ((locus_state,) if state_dir_is_configured()
                      else (locus_state, legacy_state))
    state_dirs.extend(directory for directory in available_dirs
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


def classify_control_connection_error(
    exc: BaseException,
    *,
    profile: OperatorConnectionProfile,
    operator_group: str = "locus-operators",
    process_groups: Optional[set[int]] = None,
    user_in_group_db: Optional[bool] = None,
    expected_group_gid: Optional[int] = None,
) -> str:
    """Classify Unix-socket connection errors by errno and deployment profile (LOC-R21-01).

    Never diagnoses a running system service as offline when the caller simply
    lacks refreshed supplementary group credentials or socket permissions.
    """
    err_no = getattr(exc, "errno", None)
    endpoint = str(profile.endpoint)

    if isinstance(exc, PermissionError) or err_no in {errno.EACCES, errno.EPERM}:
        if profile.deployment_mode == DeploymentMode.SYSTEM_SERVICE:
            gid = expected_group_gid
            in_db = user_in_group_db
            proc_gids = process_groups
            if gid is None or in_db is None:
                try:
                    gr = grp.getgrnam(operator_group)
                    gid = gr.gr_gid
                    if in_db is None:
                        pw = pwd.getpwuid(os.geteuid())
                        in_db = (pw.pw_gid == gid) or (pw.pw_name in gr.gr_mem)
                except KeyError:
                    gid = None
                    in_db = False
            if proc_gids is None:
                try:
                    proc_gids = set(os.getgroups()) | {os.getegid()}
                except OSError:
                    proc_gids = set()
            if in_db and gid is not None and gid not in proc_gids:
                return (
                    f"Locus is installed as a system service, and your account belongs to {operator_group}, "
                    f"but this terminal process does not have {operator_group} in its supplementary groups.\n\n"
                    f"Log out of your desktop session and log back in once so all new terminals inherit "
                    f"{operator_group} permanently (new windows opened from an existing desktop session can "
                    f"inherit stale group credentials).\n\n"
                    f"For this shell only, run:\n    newgrp {operator_group}\n\n"
                    f"No service restart is required."
                )
        return (
            f"Operator permission denied connecting to Locus control endpoint {endpoint}. "
            "Verify operator group authorization and socket permissions."
        )

    if isinstance(exc, FileNotFoundError) or err_no == errno.ENOENT:
        return f"Can't reach the Locus control service: configured endpoint is unavailable ({endpoint})."

    if isinstance(exc, ConnectionRefusedError) or err_no == errno.ECONNREFUSED:
        return f"Can't reach the Locus control service: listener is not accepting connections at {endpoint}."

    if isinstance(exc, (TimeoutError, socket.timeout)):
        return f"Locus control service did not respond before timeout ({endpoint})."

    return f"Unable to connect to Locus control service ({endpoint}): {exc}"


def _control_request(command: str, arguments: Optional[dict] = None, *,
                     expected_peer_pid: Optional[int] = None,
                     response_deadline: float = 5.0,
                     discovery_context: Optional[OperatorDiscoveryContext] = None) -> dict:
    # LOC-R20-10 & LOC-R21-02: Resolve ONE coherent profile per control operation with explicit DI.
    profile = resolve_operator_connection_profile(context=discovery_context)
    if profile.configuration_error:
        raise RuntimeError(
            f"Locus operator endpoint configuration error ({profile.configuration_error}). "
            "Verify /usr/local/share/locus/active-release.json before retrying."
        )
    if profile.transport == ControlTransport.REMOTE_HTTP:
        raise RuntimeError(
            "Remote HTTP control transport (LOCUS_CONTROL_URL) is unsupported; "
            "use the local Unix control socket."
        )
    socket_path = str(profile.endpoint)
    use_peercred = profile.transport == ControlTransport.UNIX_PEERCRED_SOCKET
    if use_peercred:
        if (
            profile.deployment_mode == DeploymentMode.SYSTEM_SERVICE
            and profile.expected_service_uid is None
            and not (gateway_env("CONTROL_SOCKET", "") or "").strip()
        ):
            raise RuntimeError(
                "Refusing automatic system-service operator connection without a trusted expected service UID."
            )
        payload_obj: dict[str, Any] = {
            "command": command,
            "arguments": arguments or {},
        }
    else:
        token = _status_key(socket_path)
        if not token:
            raise RuntimeError(
                "Locus operator access is not configured. Set LOCUS_STATUS_API_KEY "
                "or start Locus with its local status key."
            )
        payload_obj = {
            "token": token,
            "command": command,
            "arguments": arguments or {},
        }
    request = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8") + b"\n"
    submitted = False
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(5.0)
            try:
                client.connect(socket_path)
            except (OSError, TimeoutError) as exc:
                raise RuntimeError(
                    classify_control_connection_error(exc, profile=profile)
                ) from exc
            need_peer_uid = use_peercred and profile.expected_service_uid is not None
            if expected_peer_pid is not None or need_peer_uid:
                peer_option = getattr(socket, "SO_PEERCRED", None)
                if peer_option is None:
                    raise RuntimeError(
                        "Cannot verify the Locus control process identity on this platform.")
                credentials = client.getsockopt(
                    socket.SOL_SOCKET, peer_option, struct.calcsize("3i"))
                peer_pid, peer_uid, _peer_gid = struct.unpack("3i", credentials)
                if expected_peer_pid is not None and peer_pid != expected_peer_pid:
                    raise RuntimeError(
                        "The Locus control socket belongs to a different process.")
                if need_peer_uid and peer_uid != profile.expected_service_uid:
                    raise RuntimeError(
                        "The Locus operator control socket belongs to an unexpected service UID.")
            try:
                client.sendall(request)
                submitted = True
            except (OSError, TimeoutError) as exc:
                # sendall may have sent a prefix before failing. Treat a
                # state-changing command as submitted once this boundary is
                # reached; callers must not replay it automatically.
                submitted = command not in _READ_ONLY_COMMANDS
                raise RuntimeError(
                    "The Locus control command may have been submitted, but its receipt was lost; "
                    "the outcome is unknown. Inspect status before taking further action.") from exc
            client.settimeout(max(0.1, float(response_deadline)))
            chunks = bytearray()
            while len(chunks) <= 65536:
                part = client.recv(min(4096, 65537 - len(chunks)))
                if not part:
                    break
                chunks.extend(part)
                try:
                    response = json.loads(chunks)
                    if isinstance(response, dict):
                        # LOC-R20-10: Verify returned deployment identity against active-release descriptor.
                        if profile.release_id and response.get("ok") is True:
                            dep_id = response.get("deployment_identity")
                            if isinstance(dep_id, dict):
                                resp_rel = str(dep_id.get("release_id") or "").strip()
                                if resp_rel and resp_rel != profile.release_id:
                                    raise RuntimeError(
                                        f"Control response release_id {resp_rel!r} disagrees with "
                                        f"active-release descriptor {profile.release_id!r}."
                                    )
                        return response
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
            if submitted and command not in _READ_ONLY_COMMANDS:
                raise RuntimeError(
                    "The Locus control command was submitted, but its receipt was not received; "
                    "the outcome is unknown. Inspect status before taking further action.")
    except KeyboardInterrupt as exc:
        if submitted and command not in _READ_ONLY_COMMANDS:
            raise RuntimeError(
                "The Locus control command was submitted, but waiting for its receipt was interrupted; "
                "the outcome is unknown. Inspect status before taking further action.") from exc
        raise
    except (OSError, TimeoutError) as exc:
        if submitted and command not in _READ_ONLY_COMMANDS:
            raise RuntimeError(
                "The Locus control command was submitted, but its receipt was not received; "
                "the outcome is unknown. Inspect status before taking further action.") from exc
        raise RuntimeError(
            "Can't reach the Locus control service. Is Locus running?"
        ) from exc
    raise RuntimeError("Locus returned an invalid or oversized control response.")


_SHADOW_COUNTER_KEYS = frozenset({
    "observed", "matched", "mismatched", "unverified", "policy_skew",
    "state_incomparable", "policy_revision_unknown", "preview_responses",
    "transport_failures", "protocol_failures", "comparable",
    "observations_dropped", "diagnostic_records_evicted", "total",
    "dropped_records",
})
_SHADOW_BASELINE_MAX_BYTES = 8192


def _normalize_shadow_baseline(value: Any) -> dict:
    """Accept only the content-free counter snapshot emitted by status."""
    if not isinstance(value, dict):
        raise RuntimeError("Shadow baseline must be a JSON object.")
    instance_id = value.get("mirror_instance_id")
    process_id = value.get("process_id")
    if (not isinstance(instance_id, str) or not instance_id
            or len(instance_id) > 64 or type(process_id) is not int
            or process_id <= 0):
        raise RuntimeError("Shadow baseline has invalid process identity.")
    normalized = {"mirror_instance_id": instance_id, "process_id": process_id}
    for key in ("started_monotonic", "captured_monotonic"):
        number = value.get(key)
        if (isinstance(number, bool) or not isinstance(number, (int, float))
                or not math.isfinite(float(number)) or float(number) < 0):
            raise RuntimeError("Shadow baseline has invalid timing evidence.")
        normalized[key] = float(number)
    counters = value.get("counters")
    if (not isinstance(counters, dict)
            or set(counters) - _SHADOW_COUNTER_KEYS):
        raise RuntimeError("Shadow baseline has invalid counter evidence.")
    normalized["counters"] = {}
    for key, count in counters.items():
        if type(count) is not int or count < 0:
            raise RuntimeError("Shadow baseline has invalid counter evidence.")
        normalized["counters"][key] = count
    return normalized


def _save_shadow_baseline(path: str, status: dict) -> None:
    comparison = status.get("shadow_comparison")
    snapshot = (comparison.get("counter_snapshot")
                if isinstance(comparison, dict) else None)
    if not isinstance(snapshot, dict):
        raise RuntimeError("Locus has no shadow counter snapshot to capture.")
    baseline = _normalize_shadow_baseline(snapshot)
    destination = Path(path).expanduser()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(destination, flags, 0o600)
    except OSError as exc:
        raise RuntimeError(
            "Cannot create shadow baseline file; choose a new writable path.") from exc
    created = os.fstat(fd)
    try:
        payload = (json.dumps(baseline, sort_keys=True) + "\n").encode("utf-8")
        if len(payload) > _SHADOW_BASELINE_MAX_BYTES:
            raise RuntimeError("Shadow baseline is unexpectedly large.")
        with os.fdopen(fd, "wb") as handle:
            fd = -1
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        if fd >= 0:
            os.close(fd)
        try:
            current = destination.lstat()
            if (current.st_dev, current.st_ino) == (created.st_dev,
                                                     created.st_ino):
                destination.unlink()
        except OSError:
            pass
        raise


def _load_shadow_baseline(path: str) -> dict:
    source = Path(path).expanduser()
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(source, flags)
    except OSError as exc:
        raise RuntimeError("Cannot open shadow baseline file safely.") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > _SHADOW_BASELINE_MAX_BYTES:
            raise RuntimeError("Shadow baseline file is not a bounded regular file.")
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(_SHADOW_BASELINE_MAX_BYTES + 1)
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > _SHADOW_BASELINE_MAX_BYTES:
        raise RuntimeError("Shadow baseline file is too large.")
    try:
        return _normalize_shadow_baseline(json.loads(raw.decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("Shadow baseline file is not valid JSON.") from exc


def _require_ok(result: dict) -> dict:
    if result.get("ok") is not True:
        code = result.get("error", "request_failed")
        detail = result.get("detail", "")
        if code == "unsupported":
            raise RuntimeError("This Locus control action is not supported by the running version.")
        raise RuntimeError(f"Locus could not complete that action ({code})." +
                            (f" {detail}" if detail else ""))
    return result


def _capacity_generation() -> int:
    status = _require_ok(_control_request("status"))
    generation = status.get("runtime_generation")
    if not isinstance(generation, int):
        raise RuntimeError("Locus did not report a runtime generation for this capacity change.")
    return generation


def _control_status_readback(mutation_result: dict) -> dict:
    """Read authenticated state from the exact process that made the change."""
    peer_pid = mutation_result.get("control_peer_pid")
    if not isinstance(peer_pid, int) or isinstance(peer_pid, bool) or peer_pid <= 0:
        raise RuntimeError("Locus did not identify the process that handled the command.")
    identity = mutation_result.get("deployment_identity")
    observed = _require_ok(_control_request("status", expected_peer_pid=peer_pid))
    if observed.get("control_peer_pid") != peer_pid:
        raise RuntimeError("The Locus control process changed before readback; outcome is ambiguous.")
    observed_identity = observed.get("deployment_identity")
    if identity is not None and observed_identity != identity:
        raise RuntimeError("Locus deployment identity changed before readback; outcome is ambiguous.")
    return observed


def _require_capacity_audit(result: dict) -> None:
    if result.get("audit_persisted") is not True:
        raise RuntimeError(
            "The capacity change may have been applied; its durable outcome record could not be confirmed "
            "(the intent record was written). Inspect Locus status before retrying."
        )


def _capacity_override_readback(target_key: str, expected_generation,
                                expected_limit: Optional[int], mutation_result: dict) -> dict:
    observed = _control_status_readback(mutation_result)
    if observed.get("runtime_generation") != expected_generation:
        raise RuntimeError(
            "Runtime generation changed during the capacity control; read status and retry.")
    controllers = observed.get("controllers") or {}
    matches = [
        override
        for state in controllers.values() if isinstance(state, dict)
        for override in (state.get("target_capacity_overrides") or [])
        if isinstance(override, dict) and override.get("target_key") == target_key
    ]
    if expected_limit is None:
        if matches:
            raise RuntimeError("Locus did not confirm that the capacity override was cleared.")
    else:
        try:
            remaining = float(matches[0].get("remaining_seconds") or 0.0) if len(matches) == 1 else 0.0
        except (TypeError, ValueError, OverflowError):
            remaining = 0.0
        if (len(matches) != 1 or matches[0].get("limit") != expected_limit
                or remaining <= 0):
            raise RuntimeError("Locus did not confirm the active capacity override.")
    return observed


# ---- capacity-authority awareness (Slice authority-interface) ----
#
# Operator commands act on the SERVING admission authority, never on a
# hard-wired path. The serving authority is resolved from authenticated
# gateway status (the gateway is the source of truth); the local
# LOCUS_CAPACITY_MODE default applies only when the gateway does not
# name one. Drain mutations are always gateway-brokered over the
# authenticated control socket: the CLI never selects a sidecar
# instance itself, so it cannot address a different authority than the
# serving gateway. The gateway fans the mutation out to the sidecar
# when Go is authoritative and reports the exact authority
# (instance, epoch, policy) with readback. Anything unrecognized or
# unverifiable fails closed: the CLI reports an error instead of a
# guessed state.

_AUTHORITY_MODES = ("python", "shadow", "go")

def _status_draining(status: dict, mode: str) -> Optional[bool]:
    """Drain state projected from authenticated status. None = unknown."""
    projection = project_drain_state(status, mode)
    if projection.state == "draining":
        return True
    if projection.state == "accepting":
        return False
    return None
def _selected_authority_mode(status: Optional[dict] = None) -> str:
    """Resolve which capacity authority serves admission.

    An authenticated gateway status naming the authority wins (the
    gateway is the source of truth); otherwise the local
    ``LOCUS_CAPACITY_MODE`` default selects it. An unknown or
    unavailable mode raises instead of silently using another
    authority.
    """
    if isinstance(status, dict):
        section = status.get("capacity_authority")
        if isinstance(section, dict) and section.get("mode") is not None:
            mode = str(section.get("mode") or "").strip().lower()
            if mode not in _AUTHORITY_MODES:
                raise RuntimeError(
                    f"Locus reported an unknown capacity authority {mode!r}; "
                    "refusing to guess admission state.")
            return mode
        legacy = status.get("authority_mode")
        if legacy is not None:
            mode = str(legacy or "").strip().lower()
            if mode not in _AUTHORITY_MODES:
                raise RuntimeError(
                    f"Locus reported an unknown capacity authority {mode!r}; "
                    "refusing to guess admission state.")
            return mode
    try:
        from gateway.runtime.capacity_authority import configured_default_mode
        mode = configured_default_mode()
    except ValueError as exc:
        raise RuntimeError(
            f"Unknown capacity authority mode ({exc}); "
            "refusing to guess admission state.") from exc
    except Exception as exc:
        raise RuntimeError(
            "Capacity authority mode is unavailable "
            f"({type(exc).__name__}); refusing to guess admission state.") from exc
    if mode not in _AUTHORITY_MODES:
        raise RuntimeError(
            f"Unknown capacity authority {mode!r}; refusing to guess admission state.")
    return mode

def _format_authority_line(mode: str, live: dict) -> str:
    """One honest line naming the serving authority and its live state."""
    parts = []
    draining = live.get("draining")
    if draining is True:
        parts.append("paused")
    elif draining is False:
        parts.append("accepting")
    for key, label in (("active", "active"), ("queued", "queued"),
                       ("epoch", "epoch"), ("policy_revision", "policy revision")):
        value = live.get(key)
        if value is None or isinstance(value, bool):
            continue
        try:
            number = int(value)
        except (TypeError, ValueError, OverflowError):
            continue
        parts.append(f"{label} {number}" if label in ("epoch", "policy revision")
                     else f"{number} {label}")
    detail = ", ".join(parts) if parts else "live counters not reported"
    return f"Capacity authority: {mode} ({detail})"


class _PythonOperatorAuthority:
    """Operator handle for the local execution authority (python/shadow).

    Live drain state for display is projected from authenticated
    gateway status (the same payload the pause/resume readback
    verifies). The serving pause/resume path sends drain mutations
    gateway-brokered over the authenticated control socket; this
    handle's direct ``set_drain`` remains for sidecar-independent
    tooling and is not the serving path.
    """

    def __init__(self, mode: str = "python") -> None:
        self._mode = mode

    @property
    def mode(self) -> str:
        return self._mode

    def set_drain(self, draining: bool) -> dict:
        return _require_ok(_control_request("drain" if draining else "undrain"))

    def describe(self, status: dict) -> dict:
        live = controller_live_totals(status)
        live["serving_authority"] = self._mode
        live["draining"] = status.get("global_admission_draining")
        return live


class _GoOperatorAuthority:
    """Operator handle for the Go reservation sidecar when it is selected.

    Drain mutations on the serving path are gateway-brokered (see the
    ``pause``/``resume`` commands): the CLI never addresses a sidecar
    instance itself. This handle remains the direct-sidecar accessor
    for live introspection and sidecar-only operation. Live drain
    state (drain, active, queued, epoch, policy revision) for display
    comes from the status ``capacity_authority.go`` block the gateway
    reports over the authenticated control socket. Any fault fails
    closed.
    """

    mode = "go"

    def __init__(self, client=None) -> None:
        self._client = client

    def _sidecar(self):
        if self._client is None:
            # The drain is an OPERATOR-role operation; the operator
            # client is the one that owns it.
            from gateway.runtime.go_operator_client import GoOperatorAuthority
            self._client = GoOperatorAuthority()
        return self._client

    def set_drain(self, draining: bool) -> dict:
        try:
            body = self._sidecar().set_drain(bool(draining))
        except RuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            raise RuntimeError(
                f"Locus go authority did not accept the drain change ({code}); "
                "outcome is unknown. Inspect status before retrying.") from exc
        if not isinstance(body, dict):
            raise RuntimeError(
                "Locus go authority returned an unreadable drain receipt; "
                "outcome is unknown. Inspect status before retrying.")
        return body

    def snapshot_live(self) -> dict:
        try:
            snapshot = self._sidecar().snapshot()
        except RuntimeError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            raise RuntimeError(
                f"Locus go authority state is unavailable ({code}); "
                "refusing to guess admission state.") from exc
        detail = getattr(snapshot, "detail", None)
        if not isinstance(detail, dict):
            try:
                detail = dict(detail or {})
            except Exception:
                detail = {}
        draining = detail.get("draining", detail.get("drain"))
        if not isinstance(draining, bool):
            raise RuntimeError(
                "Locus go authority did not report drain state; "
                "refusing to guess admission state.")
        live: dict = {"serving_authority": "go", "draining": draining}
        for key in ("active", "queued", "epoch", "policy_revision"):
            try:
                value = detail.get(key)
                if value is None or isinstance(value, bool):
                    continue
                live[key] = int(value)
            except (TypeError, ValueError, OverflowError):
                continue
        if live.get("epoch") is None:
            try:
                epoch = int(getattr(snapshot, "believed_epoch", 0) or 0)
            except (TypeError, ValueError, OverflowError):
                epoch = 0
            if epoch:
                live["epoch"] = epoch
        return live

    def describe(self, status: dict) -> dict:
        try:
            go = go_section_of(status)
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError(
                "Locus did not report its Go authority identity; "
                "refusing to guess admission state.") from exc
        live_block = go.get("live") or {}
        if live_block.get("unavailable") is not None:
            raise RuntimeError(
                "Locus go authority state is unavailable "
                "(%s); refusing to guess admission state."
                % (live_block.get("unavailable"),))
        draining = live_block.get("draining")
        if not isinstance(draining, bool):
            raise RuntimeError(
                "Locus go authority did not report drain state; "
                "refusing to guess admission state.")
        live: dict = {"serving_authority": "go", "draining": draining}
        for key in ("active", "queued", "epoch", "policy_revision",
                    "retained", "uncertain"):
            try:
                value = live_block.get(key)
                if value is None or isinstance(value, bool):
                    continue
                live[key] = int(value)
            except (TypeError, ValueError, OverflowError):
                continue
        epoch = live_block.get("authority_epoch")
        try:
            if live.get("epoch") is None and epoch is not None:
                live["epoch"] = int(epoch)
        except (TypeError, ValueError, OverflowError):
            pass
        return live


def _authority_client(mode: str):
    """Return the operator handle for the selected authority.

    Separated for tests: a fake dual authority can be injected here to
    prove each command touches only the selected authority.
    """
    if mode == "go":
        return _GoOperatorAuthority()
    if mode in ("python", "shadow"):
        return _PythonOperatorAuthority(mode)
    raise RuntimeError(
        f"Unknown capacity authority {mode!r}; refusing to guess admission state.")


def _report_authority_live(observed: dict) -> str:
    """Label which authority served the answer, with its live state.

    Raises (fail closed) when the selected authority cannot be read.
    """
    mode = _selected_authority_mode(observed)
    live = _authority_client(mode).describe(observed)
    return _format_authority_line(mode, live)


def _short_target(target_key: str) -> str:
    """A target key, shortened for a table column."""
    text = str(target_key or "")
    return text if len(text) <= 26 else text[:23] + "..."


def _print_capacity_inspection(report: dict) -> None:
    """Print the capacity inspector's report as a readable table.

    The report is content-free by construction: identifiers, limits,
    counts and typed reasons only.
    """
    authority = report.get("authority") or {}
    print("Capacity authority: %s" % (report.get("authority_mode", "unknown")))
    if authority.get("unavailable"):
        print("  authority unavailable: %s" % authority.get("unavailable"))
    else:
        print("  gateway capacity: %s   default provider cap: %s   default model cap: %s"
              % (authority.get("gateway_capacity"),
                 authority.get("default_provider_cap"),
                 authority.get("default_model_cap")))
        if authority.get("recovery_pending"):
            print("  the authority is holding a recovery gate: new grants are refused")
    targets = report.get("targets") or []
    if not targets:
        print("No provider target is tracked yet.")
        return
    print("")
    print("%-26s %-9s %-9s %-9s %-9s  %-16s %s"
          % ("TARGET", "CONFIGURED", "QUALIFIED", "LEARNED", "EFFECTIVE",
             "RECOVERY", "ADJUSTMENT"))
    for row in targets:
        print("%-26s %-9s %-9s %-9s %-9s  %-16s %s"
              % (_short_target(row.get("target_key")),
                 row.get("configured_limit"),
                 row.get("qualified_limit"),
                 row.get("learned_limit"),
                 row.get("effective_limit"),
                 row.get("recovery_state"),
                 row.get("adjustment_reason") or "-"))
    summary = report.get("summary") or {}
    print("")
    print("Targets: %s   overridden: %s   contracted: %s   recovering: %s   probing: %s"
          % (summary.get("targets"), summary.get("overridden"),
             summary.get("contracted"), summary.get("recovering"),
             summary.get("probing")))
    for error in report.get("errors") or []:
        print("Controller %s could not publish its capacity facts: %s"
              % (error.get("controller"), error.get("error")))


def _print_credentials(result: dict, *, as_json: bool = False) -> None:
    """Render the authenticated control plane's safe credential projection."""
    if as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    if result.get("available") is False:
        print(str(result.get("message") or
                  "Managed credential storage is not configured."))
        return
    rows = result.get("credentials") or []
    if not rows:
        print("No managed provider credentials are configured.")
        return
    print("%-18s %-18s %-10s %-12s %-12s %-10s %s" % (
        "PROVIDER", "ACCOUNT", "VERSION", "STATUS", "EXPIRES",
        "IN-FLIGHT", "FINGERPRINT"))
    for row in rows:
        if not isinstance(row, dict):
            continue
        expires = row.get("expires_at")
        expires_text = (time.strftime("%Y-%m-%d", time.gmtime(expires))
                        if isinstance(expires, (int, float)) else "never")
        inflight = row.get("inflight")
        inflight_text = (str(inflight) if isinstance(inflight, int)
                         and not isinstance(inflight, bool) else "unknown")
        print("%-18s %-18s %-10s %-12s %-12s %-10s %s" % (
            str(row.get("provider") or "unknown")[:18],
            str(row.get("account") or "unknown")[:18],
            str(row.get("version") or "unknown")[:10],
            str(row.get("status") or "unknown")[:12],
            expires_text, inflight_text,
            str(row.get("fingerprint") or "unknown")[:64],
        ))
    if result.get("truncated"):
        print("Showing %d of %d managed credential versions." % (
            len(rows), result.get("total", len(rows))))


def _print_provider_inventory(providers: list[dict], *, as_json: bool = False) -> None:
    """Render the safe configured provider inventory."""
    if as_json:
        print(json.dumps({"providers": providers}, indent=2, sort_keys=True))
        return
    if not providers:
        print("No configured providers were reported by the serving gateway.")
        return
    print("%-20s %-30s %-26s %-30s %s" % (
        "PROVIDER", "ENVIRONMENTS", "ACCOUNTS", "API CAPABILITIES", "MODELS"))
    for item in providers:
        accounts = item.get("accounts") or []
        account_text = ", ".join(
            "%s (%s)" % (row.get("account", "unknown"),
                         row.get("managed_key_state", "unknown"))
            for row in accounts if isinstance(row, dict)) or "—"
        models = ", ".join(
            row.get("model", "") for row in item.get("models", ())
            if isinstance(row, dict)) or "—"
        capabilities = item.get("provider_capabilities") or {}
        validate = ("yes" if capabilities.get("can_validate") is True else
                    "no" if capabilities.get("can_validate") is False else
                    "unknown")
        create = ("API" if capabilities.get("can_create") is True else
                  "manual" if capabilities.get("can_create") is False else
                  "unknown")
        revoke = ("yes" if capabilities.get("can_revoke") is True else
                  "no" if capabilities.get("can_revoke") is False else
                  "unknown")
        api_summary = f"validate {validate}; create {create}; upstream revoke {revoke}"
        print("%-20s %-30s %-26s %-30s %s" % (
            str(item.get("provider") or "unknown")[:20],
            ", ".join(item.get("environments") or ())[:30] or "—",
            account_text[:26], api_summary, models))


def _print_status(result: dict, *, as_json: bool = False) -> None:
    if as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    if result.get("shadow_qualification_baseline_saved"):
        print("Shadow qualification baseline saved (mode 0600).")
    receipt = result.get("deployment_receipt") or {}
    version = receipt.get("generation", receipt.get("version"))
    uptime = result.get("uptime_seconds")
    print("Locus is running" + (f" (up {int(uptime)} seconds)" if isinstance(uptime, (int, float)) else ""))
    global_draining = result.get("global_admission_draining")
    if global_draining is None:
        print("Global admission: unknown")
    else:
        print("Global admission: " + ("paused" if global_draining else "open"))
    provenance = result.get("global_admission_drain_provenance")
    if isinstance(provenance, dict) and global_draining:
        since = provenance.get("since")
        since_text = (" since " + time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime(since))
            if isinstance(since, (int, float)) else "")
        action_id = str(provenance.get("operator_action_id") or "")
        release = str(provenance.get("deployment_release_id") or "")
        detail = ("origin={origin}, reason={reason}{since}{release}{action}".format(
            origin=str(provenance.get("origin") or "unknown"),
            reason=str(provenance.get("reason_code") or "unknown"),
            since=since_text,
            release=(", release " + release) if release else "",
            action=(", action " + action_id) if action_id else ""))
        print("Pause provenance: " + detail)
    serving = result.get("serving_authority") or "python"
    live = result.get("authority_live")
    if not isinstance(live, dict):
        live = {}
    print(_format_authority_line(serving, live))
    if version is not None:
        print(f"Configuration: generation {version}")
    alignment = result.get("release_alignment") or {}
    if alignment:
        cli = alignment.get("cli") or {}
        gateway = alignment.get("gateway") or {}
        dashboard = alignment.get("dashboard") or {}
        print("CLI release: " + str(cli.get("release_id", "unknown")))
        print("Gateway release: " + str(gateway.get("release_id", "unknown"))
              + " · PID " + str(gateway.get("pid", "unknown"))
              + " · runtime generation " + str(gateway.get("runtime_generation", "unknown")))
        print("Dashboard release: " + str(dashboard.get("release_id", "unknown"))
              + " · PID " + str(dashboard.get("pid", "unknown")))
        if alignment.get("warning"):
            print("Warning: " + str(alignment["warning"]))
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
        admission = "paused" if route.get("draining") else "accepting"
        provider_health = str(route.get("health_state", "unknown"))
        circuit = str(route.get("availability_state", "unknown"))
        print(f"{name}: admission {admission}, provider health {provider_health}, "
              f"circuit {circuit}, {route.get('active_upstream', 0)} active, "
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
                "locus route pause jev · locus deployment history"),
    )
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("start", help="start the gateway in this terminal")
    status = commands.add_parser("status", help="show whether the gateway and routes are ready")
    status.add_argument("--json", action="store_true", help="show the full status as JSON")
    shadow_window = status.add_mutually_exclusive_group()
    shadow_window.add_argument(
        "--capture-shadow-baseline", metavar="PATH",
        help="save a private baseline for a later shadow qualification window")
    shadow_window.add_argument(
        "--shadow-baseline", metavar="PATH",
        help="report shadow qualification-window deltas from a saved baseline")
    doctor = commands.add_parser("doctor", help="diagnose deployment and runtime health")
    doctor.add_argument("--json", action="store_true", help="print health checks as JSON")
    configuration = commands.add_parser(
        "config", help="validate the local gateway configuration")
    config_action = configuration.add_subparsers(
        dest="config_action", required=True)
    config_validate = config_action.add_parser(
        "validate", help="validate a TOML configuration file")
    config_validate.add_argument(
        "--config", required=True, help="path to the Locus TOML file")
    dashboard = commands.add_parser("dashboard", help="open the existing local operations dashboard")
    dashboard.add_argument("--no-open", action="store_true",
                           help="verify availability and print the URL only")
    dashboard.add_argument("--port", type=int, default=18800,
                           help="managed dashboard loopback port (default: 18800)")
    dashboard.add_argument("--serve", action="store_true",
                           help="explicitly launch a foreground development dashboard server")
    pause_cmd = commands.add_parser("pause", help="stop accepting new requests while active work finishes")
    pause_cmd.add_argument("--json", action="store_true", help="emit typed JSON result")
    pause_cmd.add_argument("--action-id", default="", help="stable operator mutation identifier")
    resume_cmd = commands.add_parser("resume", help="accept new requests again")
    resume_cmd.add_argument("--json", action="store_true", help="emit typed JSON result")
    resume_cmd.add_argument("--action-id", default="", help="stable operator mutation identifier")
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
    capacity = commands.add_parser("capacity", help="freeze adaptation or set a temporary target override")
    capacity_action = capacity.add_subparsers(dest="capacity_action", required=True)
    for action in ("freeze", "unfreeze"):
        sub = capacity_action.add_parser(action)
        sub.add_argument("--reason", default="operator investigation")
    override = capacity_action.add_parser("override", help="set a bounded, expiring target limit")
    override.add_argument("--target-key", required=True, help="pinned provider:account:environment:model:endpoint identity")
    override.add_argument("--model", required=True)
    override.add_argument("--limit", required=True, type=int)
    override.add_argument("--ttl-seconds", required=True, type=float)
    override.add_argument("--reason", required=True)
    clear = capacity_action.add_parser("clear", help="clear a temporary target override")
    clear.add_argument("--target-key", required=True)
    clear.add_argument("--reason", default="operator cleared")
    reconcile = capacity_action.add_parser(
        "reconcile",
        help="approve the operator half of a sidecar recovery transfer")
    reconcile.add_argument("--reason", default="operator recovery approval")
    inspect = capacity_action.add_parser(
        "inspect",
        help="show the configured, qualified, learned and effective limits per target")
    inspect.add_argument("--json", action="store_true",
                         help="show the full report as JSON")
    credentials = commands.add_parser(
        "credentials", help="inspect managed provider credential metadata")
    credential_actions = credentials.add_subparsers(
        dest="credentials_action", required=True)
    credential_list = credential_actions.add_parser(
        "list", help="list safe provider/account metadata without secrets")
    credential_list.add_argument("--json", action="store_true")
    providers = commands.add_parser(
        "providers", help="inspect configured provider identities")
    provider_actions = providers.add_subparsers(
        dest="providers_action", required=True)
    provider_list = provider_actions.add_parser(
        "list", help="list providers, models, accounts, and API capabilities")
    provider_list.add_argument("--json", action="store_true")
    cache_cmd = commands.add_parser(
        "cache", help="inspect content-free cache-locality and optimization diagnostics")
    cache_actions = cache_cmd.add_subparsers(
        dest="cache_action", required=True)
    for _sub_name, _sub_help in (
        ("status", "show cache-locality store status and feature state"),
        ("report", "show combined cache intelligence and reuse summary"),
        ("locality", "show comparative locality observation counts and freshness"),
        ("migrations", "show session migration and affinity policy summary"),
        ("economics", "show cache prediction error and economic summary"),
        ("preservation", "show cache preservation policy and enablement state"),
    ):
        _sub = cache_actions.add_parser(_sub_name, help=_sub_help)
        _sub.add_argument("--json", action="store_true")
    admin = commands.add_parser("admin", help="manage local dashboard administrator access")
    admin_actions = admin.add_subparsers(dest="admin_action", required=True)
    admin_actions.add_parser("create", help="enroll the first dashboard administrator")
    admin_actions.add_parser("password", help="change the dashboard administrator password")
    deployment = commands.add_parser("deployment", help="inspect deployment transactions")
    deployment_actions = deployment.add_subparsers(dest="deployment_action", required=True)
    history = deployment_actions.add_parser("history", help="show deployment transaction history")
    history.add_argument("--journal", default=None,
                         help="journal path (default: ~/.local/state/locus/deployment-transaction.json)")
    history.add_argument("--json", action="store_true", help="print the safe history projection as JSON")
    keys = commands.add_parser("keys", help="manage Locus application keys")
    keys.add_argument("--config", default=None,
                      help="TOML settings file used by the serving gateway")
    key_actions = keys.add_subparsers(dest="keys_action", required=True)
    key_list = key_actions.add_parser("list", help="list safe application-key metadata")
    key_list.add_argument("--json", action="store_true")
    key_mig = key_actions.add_parser(
        "migration-plan",
        help="show read-only authenticated-credential migration readiness plan",
    )
    key_mig.add_argument("--json", action="store_true")
    key_create = key_actions.add_parser("create", help="issue one application key")
    key_create.add_argument("name")
    key_create.add_argument(
        "--principal-id", default=None,
        help="authorization and quota principal (defaults to the key label)")
    key_create.add_argument("--environment", action="append", dest="environments",
                            help="allowed production route; repeat to select several")
    key_create.add_argument("--application", action="append", dest="applications",
                            help="application served by a shared key; repeat as needed")
    key_create.add_argument("--model", action="append", dest="models",
                            help="exact model restriction; repeat as needed")
    key_create.add_argument("--provider", action="append", dest="providers",
                            help="provider restriction; repeat as needed")
    key_create.add_argument("--account", action="append", dest="accounts",
                            help="account restriction; repeat as needed")
    key_create.add_argument("--allow-multiple", action="store_true",
                            help="allow another active key for this client")
    key_create.add_argument("--yes", action="store_true",
                            help="confirm issuance without an interactive prompt")
    key_rotate = key_actions.add_parser("rotate", help="rotate or stage one key")
    key_rotate.add_argument("key_id")
    key_rotate.add_argument("--stage", action="store_true",
                            help="keep the predecessor active for verified overlap")
    key_rotate.add_argument("--yes", action="store_true",
                            help="confirm rotation without an interactive prompt")
    key_actions.add_parser("retire", help="retire a predecessor after successor proof")
    key_actions.choices["retire"].add_argument("key_id")
    key_actions.choices["retire"].add_argument("--yes", action="store_true",
                            help="confirm retirement without an interactive prompt")
    key_actions.add_parser("revoke", help="revoke a key or cancel a staged candidate")
    key_actions.choices["revoke"].add_argument("key_id")
    key_actions.choices["revoke"].add_argument("--yes", action="store_true",
                            help="confirm revocation without an interactive prompt")
    rotation = key_actions.add_parser(
        "rotation", help="inspect or complete a staged key rotation")
    rotation_actions = rotation.add_subparsers(
        dest="rotation_action", required=True)
    rotation_status = rotation_actions.add_parser(
        "status", help="show staged rotation state by candidate key ID")
    rotation_status.add_argument("rotation_id")
    for action in ("commit", "cancel"):
        command = rotation_actions.add_parser(
            action, help=("retire the predecessor after proof" if action == "commit"
                          else "revoke the staged candidate"))
        command.add_argument("rotation_id")
        if action in ("commit", "cancel"):
            command.add_argument("--yes", action="store_true",
                                 help="confirm rotation without an interactive prompt")
    return parser


def _confirm_key_mutation(options, description: str) -> bool:
    """Compatibility seam for application-key mutation confirmation."""
    from gateway.runtime.operator_keys_cli import confirm_key_mutation
    return confirm_key_mutation(options, description)


def _application_key_context(config_path, *, open_store=True):
    """Compatibility seam for application-key config and store selection."""
    from gateway.runtime.operator_keys_cli import application_key_context
    return application_key_context(config_path, open_store=open_store)


def _application_key_command(options) -> int:
    """CLI adapter preserving test and downstream injection seams."""
    from gateway.runtime.operator_keys_cli import run_application_key_command
    return run_application_key_command(
        options, context_factory=_application_key_context,
        confirm_mutation=_confirm_key_mutation, getpass_fn=getpass)


def _admin_password_command(action: str) -> int:
    # The administrator account belongs to the control plane, not to the
    # dashboard: the CLI manages the same account the dashboard logs in
    # with, and neither imports the other's module to reach it.
    from gateway.control.admin_accounts import AdminAccountStore, validate_username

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
    if args and args[0] in ("help", "--help", "-h"):
        _build_parser().print_help()
        return 0
    # Preserve the historical bare invocation and flag-only gateway
    # configuration form. An unrecognized word is much more likely to be a
    # misspelled operator command than a gateway option; parsing it here keeps
    # it from accidentally starting another foreground gateway.
    if not args or args[0].startswith("-"):
        return start_gateway(args)
    if args[0] == "start":
        # Let the established server parser handle all gateway flags so the
        # friendly alias does not fork or reinterpret its configuration API.
        return start_gateway(args[1:])
    parser = _build_parser()
    options = parser.parse_args(args)
    try:
        if options.command == "keys":
            try:
                return _application_key_command(options)
            except RuntimeError:
                raise
            except (OSError, TypeError, ValueError) as exc:
                raise RuntimeError(str(exc)) from exc
        if options.command == "credentials":
            result = _require_ok(_control_request("credentials"))
            _print_credentials(result, as_json=options.json)
            return 0
        if options.command == "providers" and options.providers_action == "list":
            from gateway.runtime.operator_provider_inventory import (
                project_provider_inventory,
            )
            status = _require_ok(_control_request("status"))
            try:
                credential_status = _require_ok(
                    _control_request("credentials"))
            except RuntimeError:
                credential_status = {}
            providers = project_provider_inventory(status, credential_status)
            _print_provider_inventory(providers, as_json=options.json)
            return 0
        if options.command == "deployment":
            from pathlib import Path
            from gateway.deployment.journal import list_transaction_history

            journal = (Path(options.journal).expanduser() if options.journal else
                       (locus_state_paths().state_dir
                        / "deployment-transaction.json"
                        if state_dir_is_configured() else
                        Path.home() / ".local/state/locus/deployment-transaction.json"))
            try:
                views = list_transaction_history(journal)
            except (OSError, ValueError) as exc:
                raise RuntimeError(f"Unable to read deployment history ({type(exc).__name__}).") from exc
            if not views:
                print("No deployment transaction journal found.")
                return 0
            if options.json:
                print(json.dumps({"transactions": views}, indent=2, sort_keys=True))
            else:
                for view in views:
                    print(f"Transaction: {view['transaction_id'] or 'legacy'}")
                    print(f"Operation: {view.get('operation', 'upgrade')}")
                    print(f"State: {view['state']}")
                    print(f"Candidate release: {view['candidate_release_id'] or 'unknown'}")
                    print(f"Previous release: {view['previous_release_id'] or 'unknown'}")
                    for event in view["events"]:
                        stamp = f" at {event['at']}" if event["at"] else ""
                        print(f"  {event['sequence']}: {event['state']}{stamp}")
                    print()
            return 0
        if options.command == "dashboard":
            if options.serve:
                return start_dashboard(["--port", str(options.port)])
            url = dashboard_url(options.port)
            verify_dashboard(url)
            print(url)
            if not options.no_open and not webbrowser.open(url):
                raise RuntimeError(
                    "The dashboard is available, but no graphical browser could be opened. "
                    "Use --no-open to print its URL.")
            return 0
        if options.command == "admin":
            return _admin_password_command(options.admin_action)
        if options.command == "status":
            if options.shadow_baseline:
                baseline = _load_shadow_baseline(options.shadow_baseline)
                status = _require_ok(_control_request("status", {
                    "shadow_qualification_baseline": baseline,
                }))
            else:
                status = _require_ok(_control_request("status"))
                if options.capture_shadow_baseline:
                    _save_shadow_baseline(
                        options.capture_shadow_baseline, status)
                    status["shadow_qualification_baseline_saved"] = True
            authority_mode = _selected_authority_mode(status)
            authority_live = _authority_client(authority_mode).describe(status)
            status["serving_authority"] = authority_mode
            status["authority_live"] = authority_live
            status["release_alignment"] = release_alignment(status)
            _print_status(status, as_json=options.json)
            return 0
        if options.command == "doctor":
            status = _require_ok(_control_request("status"))
            try:
                managed_credentials = _require_ok(
                    _control_request("credentials"))
            except RuntimeError:
                # Keep the rest of the offline report useful when the running
                # gateway predates or cannot serve the credential projection.
                managed_credentials = {"available": False}
            try:
                authority_mode = _selected_authority_mode(status)
            except RuntimeError:
                authority_mode = "unknown"
                status["authority_live"] = {"unavailable": "serving_authority_unavailable"}
            status["serving_authority"] = authority_mode
            if authority_mode != "unknown":
                try:
                    status["authority_live"] = _authority_client(authority_mode).describe(status)
                except RuntimeError:
                    section = status.get("capacity_authority")
                    go = section.get("go") if isinstance(section, dict) else None
                    live = go.get("live") if isinstance(go, dict) else None
                    unavailable = (live.get("unavailable")
                                   if isinstance(live, dict) else None)
                    status["authority_live"] = {
                        "unavailable": str(unavailable or "authority_status_unavailable")[:64]}
            status["release_alignment"] = release_alignment(status)
            observed_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            report = doctor_report(
                status, observed_at=observed_at,
                managed_credentials=managed_credentials)
            if options.json:
                print(json.dumps(report, indent=2, sort_keys=True))
            else:
                print(f"Locus doctor: {report['overall']} (observed {report['observed_at']})")
                for name, check in report["checks"].items():
                    print(f"{check['status']}: {name}: {check['summary']}")
            return {"PASS": 0, "FAIL": 1, "UNKNOWN": 2}.get(
                report["overall"], 2)
        if options.command == "config" and options.config_action == "validate":
            from gateway.config import (
                ConfigFileError, load_initial_config, validate_gateway_config,
            )
            try:
                config = load_initial_config(options.config)
                validate_gateway_config(config)
            except (ConfigFileError, ValueError) as exc:
                raise RuntimeError(
                    f"Invalid Locus configuration: {exc}") from None
            print("Locus configuration is valid.")
            return 0
        if options.command in ("pause", "resume"):
            want_draining = options.command == "pause"
            # The action id correlates this operator mutation with the
            # admission drain provenance recorded by the gateway (bounded,
            # content-free; caller may supply a stable id for reconciliation).
            explicit_action_id = str(getattr(options, "action_id", "") or "").strip()[:128]
            operator_action_id = explicit_action_id or uuid.uuid4().hex[:16]
            as_json = bool(getattr(options, "json", False))
            # Fail fast on a misconfigured local default before any
            # control use (a misspelled mode must never select an
            # authority). Selection itself comes from authenticated
            # status below.
            _selected_authority_mode()
            # The serving authority is resolved from authenticated
            # gateway status, never the CLI environment: the mutation
            # must address the exact authority the gateway serves.
            # Status failure fails the command closed.
            pre = _require_ok(_control_request("status"))
            authority_mode = _selected_authority_mode(pre)
            pre_projection = project_drain_state(pre, authority_mode)
            if options.command == "resume" and pre_projection.state == "accepting":
                if as_json:
                    live = _authority_client(authority_mode).describe(pre)
                    print(json.dumps({
                        "ok": True,
                        "command": "resume",
                        "changed": False,
                        "drain_state": "accepting",
                        "drain_projection": pre_projection.to_dict(),
                        "operator_action_id": operator_action_id,
                        "serving_authority": authority_mode,
                        "authority_live": live,
                        "uncertain": False,
                    }, indent=2, sort_keys=True))
                else:
                    print("Locus admission is already active; no change sent.")
                return 0
            result = _require_ok(_control_request(
                "drain" if want_draining else "undrain",
                {"operator_action_id": operator_action_id}
                if not want_draining else {
                    "reason_code": "operator_pause",
                    "operator_action_id": operator_action_id,
                }))
            if result.get("partial_success") is True:
                failed = result.get("failed_routes") or []
                go_error = (result.get("go_authority") or {}).get("error")
                detail = ("; Go authority: %s" % go_error) if go_error else ""
                raise RuntimeError(
                    "Locus changed admission state only partially; affected routes: " +
                    (", ".join(str(name) for name in failed) or "global admission") +
                    detail)
            observed = _control_status_readback(result)
            if authority_mode == "go":
                live = verify_go_drain(pre, observed, want_draining)
            else:
                live = verify_python_drain(pre, observed, want_draining)
            post_projection = project_drain_state(observed, authority_mode)
            if as_json:
                print(json.dumps({
                    "ok": True,
                    "command": options.command,
                    "changed": True,
                    "drain_state": post_projection.state,
                    "drain_projection": post_projection.to_dict(),
                    "operator_action_id": operator_action_id,
                    "serving_authority": authority_mode,
                    "authority_live": live,
                    "uncertain": False,
                }, indent=2, sort_keys=True))
                return 0
            authority_line = _format_authority_line(authority_mode, live)
            if options.command == "pause":
                print("Locus is paused; active requests will finish.")
                print(authority_line)
            else:
                controllers = observed.get("controllers") or {}
                print("Locus admission resumed.")
                if (isinstance(controllers, dict) and controllers
                        and authority_mode != "go"):
                    total = len(controllers)
                    accepting = sum(1 for state in controllers.values()
                                    if isinstance(state, dict) and not bool(state.get("draining")))
                    print("Global drain: OFF")
                    print(f"Routes accepting admission: {accepting}/{total}")
                print(authority_line)
                print("Note: Resume does not reset provider rate limits or override")
                print("model eligibility, credentials, or budget restrictions.")
            return 0
        if options.command == "stop":
            try:
                grace = float(options.grace)
                if not math.isfinite(grace) or grace < 0 or grace > 3600:
                    raise RuntimeError("Stop grace must be between 0 and 3600 seconds.")
                result = _require_ok(_control_request(
                    "stop", {"grace_seconds": grace},
                    response_deadline=max(5.0, grace) + 10.0))
            except RuntimeError as exc:
                print(str(exc), file=sys.stderr)
                return 1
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
            result = _require_ok(_control_request(action, arguments))
            observed = _control_status_readback(result)
            disabled = observed.get("disabled_routes") or {}
            is_disabled = options.name in disabled
            route_versions = observed.get("route_state_versions") or {}
            if (is_disabled is not pause
                    or route_versions.get(options.name) != result.get("version")):
                raise RuntimeError(
                    f"Locus did not confirm the requested route state for {options.name}.")
            if pause:
                print(f"Route {options.name} is paused.")
            else:
                effective = result.get("effective_enabled")
                if effective is False:
                    print(f"Route {options.name} runtime pause lifted; route remains unavailable by policy.")
                else:
                    print(f"Route {options.name} runtime pause lifted.")
            return 0
        if options.command == "cache":
            status = _require_ok(_control_request("status"))
            intel = dict(status.get("cache_intelligence") or {})
            feat = dict((status.get("feature_status") or {}).get("cache_affinity") or {})
            report = {
                "view": options.cache_action,
                "cache_intelligence": intel,
                "feature_status": feat,
                "preservation_enabled": False,
            }
            if getattr(options, "json", False):
                print(json.dumps(report, indent=2, sort_keys=True))
            else:
                print(
                    f"Cache [{options.cache_action}]: active_entries={intel.get('active_entries', 0)}, "
                    f"pos={intel.get('positive_observations', 0)}, "
                    f"neg={intel.get('negative_observations', 0)}, "
                    f"unknown={intel.get('unknown_observations', 0)}, "
                    f"dedup={intel.get('deduplicated_observations', 0)}, "
                    f"mae_tokens={intel.get('mean_absolute_prediction_error_tokens', 'n/a')}"
                )
            return 0
        if options.command == "capacity":
            if options.capacity_action == "inspect":
                # READ-ONLY: the report mutates nothing, so it carries
                # no generation pin and claims no state change.
                report = _require_ok(_control_request("capacity_inspect"))
                if getattr(options, "json", False):
                    print(json.dumps(report, indent=2, sort_keys=True))
                else:
                    _print_capacity_inspection(report)
                return 0
            if options.capacity_action in {"freeze", "unfreeze"}:
                frozen = options.capacity_action == "freeze"
                expected_generation = _capacity_generation()
                result = _require_ok(_control_request("capacity_freeze", {
                    "frozen": frozen, "reason": options.reason,
                    "expected_generation": expected_generation,
                }))
                if result.get("partial_success") is True:
                    failed = [name for name, value in (result.get("controllers") or {}).items()
                              if isinstance(value, dict) and value.get("error")]
                    raise RuntimeError(
                        "Capacity freeze was only applied to some controllers: "
                        + ", ".join(failed))
                if result.get("runtime_generation") != expected_generation:
                    raise RuntimeError("Capacity freeze applied to an unexpected runtime generation.")
                _require_capacity_audit(result)
                observed = _control_status_readback(result)
                if observed.get("runtime_generation") != result.get("runtime_generation"):
                    raise RuntimeError(
                        "Runtime generation changed during the capacity control; read status and retry.")
                controllers = observed.get("controllers") or {}
                mismatched = [
                    str(name) for name, state in controllers.items()
                    if not isinstance(state, dict)
                    or bool(state.get("adaptive_frozen")) is not frozen
                ]
                if not controllers or mismatched:
                    raise RuntimeError(
                        "Locus did not confirm the requested adaptive freeze state" +
                        (": " + ", ".join(mismatched) if mismatched else "."))
                print("Adaptive capacity is frozen." if frozen
                      else "Adaptive capacity is unfrozen.")
                print(_report_authority_live(observed))
                return 0
            if options.capacity_action == "reconcile":
                expected_generation = _capacity_generation()
                result = _require_ok(_control_request("capacity_reconcile", {
                    "expected_generation": expected_generation,
                }))
                if result.get("runtime_generation") != expected_generation:
                    raise RuntimeError(
                        "Recovery reconcile ran against an unexpected runtime generation.")
                if not result.get("claimed"):
                    print("No pending sidecar recovery claim was outstanding.")
                    return 0
                print(f"Reconciled {result.get('reconciled')} recovered reservation(s).")
                _report_authority_live(_control_status_readback(result))
                return 0
            if options.capacity_action == "override":
                expected_generation = _capacity_generation()
                result = _require_ok(_control_request("capacity_override", {
                    "target_key": options.target_key, "model": options.model,
                    "limit": options.limit, "ttl_seconds": options.ttl_seconds,
                    "reason": options.reason,
                    "expected_generation": expected_generation,
                }))
                _require_capacity_audit(result)
                if result.get("runtime_generation") != expected_generation:
                    raise RuntimeError("Capacity override applied to an unexpected runtime generation.")
                observed = _capacity_override_readback(
                    options.target_key, result.get("runtime_generation"),
                    options.limit, result)
                print(f"Capacity target override set to {result.get('limit')} for {result.get('expires_in_seconds')} seconds.")
                print(_report_authority_live(observed))
                return 0
            expected_generation = _capacity_generation()
            result = _require_ok(_control_request("capacity_override_clear", {
                "target_key": options.target_key, "reason": options.reason,
                "expected_generation": expected_generation,
            }))
            _require_capacity_audit(result)
            if result.get("runtime_generation") != expected_generation:
                raise RuntimeError("Capacity override cleared in an unexpected runtime generation.")
            observed = _capacity_override_readback(
                options.target_key, result.get("runtime_generation"), None, result)
            print("Capacity target override cleared." if result.get("cleared")
                  else "No capacity target override was active.")
            print(_report_authority_live(observed))
            return 0
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    parser.error("unknown command")
