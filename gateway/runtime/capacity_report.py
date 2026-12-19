"""The capacity report: the limit in force per provider target, and why.

One owner for the REPORT. The projection itself lives in
``gateway.capacity_inspector``; this module owns how the report is
ASSEMBLED from a running deployment:

- the admission controllers' own capacity facts, read under the
  runtime's publication lock, so the report describes the generation
  that is serving;
- the serving authority's capacity view, read through the RUNTIME's
  own client -- the same client the runtime serves with -- so the
  report describes the authority this deployment actually uses.

Both the operator control socket and the operator UI read the report
from here, so there is one assembly path and no second reading of a
limit.

The report is READ-ONLY. It decides no limit, publishes no policy and
never contacts a provider. An unreachable authority is reported as
unavailable; it is never read as "no limits".
"""

from __future__ import annotations

import threading
from typing import Any, Dict

from gateway.capacity_inspector import inspect_capacity
from gateway.runtime.capacity_authority import configured_default_mode


def authority_client(handler: Any, runtime: Any = None) -> Any:
    """The worker-role authority client the runtime serves with.

    The composition creates the client and the runtime carries it, so
    the caller RECEIVES the client instead of looking one up in a
    process-global registry. ``None`` means the deployment is not
    serving under the Go authority; the report then says so instead of
    contacting a sidecar nobody published to.
    """
    runtime = runtime or _serving_runtime(handler)
    return getattr(runtime, "go_capacity_client", None)


def _serving_runtime(handler: Any) -> Any:
    server_application = getattr(
        getattr(handler, "server", None), "application", None)
    if server_application is not None:
        return getattr(server_application, "runtime", None)
    return getattr(handler, "runtime", None)


def _serving_snapshot(handler: Any, runtime_override: Any = None):
    """Take one coherent view of the active runtime's capacity bindings."""
    runtime = runtime_override or _serving_runtime(handler)
    lock = (getattr(runtime, "_publication_lock", None)
            or getattr(handler, "_runtime_publication_lock", None)
            or threading.RLock())
    try:
        with lock:
            generation = getattr(runtime, "generation", None)
            if generation is not None:
                active_controllers = dict(
                    getattr(generation, "controllers", None) or {})
                config = getattr(generation, "config", None)
                mode = (getattr(generation, "capacity_mode", "")
                        or configured_default_mode(config))
            elif getattr(
                    getattr(handler, "server", None), "application", None
            ) is not None:
                # An attached serving application is authoritative even if a
                # broken/missing runtime prevents a generation read. Never
                # combine it with stale handler controller mirrors.
                active_controllers = {}
                config = None
                mode = configured_default_mode(config)
            else:
                active_controllers = dict(
                    getattr(handler, "admission_controllers", None) or {})
                config = getattr(handler, "config", None)
                mode = configured_default_mode(config)
            client = getattr(runtime, "go_capacity_client", None)
            return active_controllers, mode, client
    except Exception:
        return {}, configured_default_mode(
            getattr(handler, "config", None)), None


def controllers(handler: Any, runtime: Any = None) -> Dict[str, Any]:
    """The active generation's controllers; legacy mirrors only pre-runtime."""
    runtime = runtime or _serving_runtime(handler)
    lock = (getattr(runtime, "_publication_lock", None)
            or getattr(handler, "_runtime_publication_lock", None)
            or threading.RLock())
    try:
        with lock:
            generation = getattr(runtime, "generation", None)
            if generation is not None:
                return dict(
                    getattr(generation, "controllers", None) or {})
            if getattr(
                    getattr(handler, "server", None), "application", None
            ) is not None:
                return {}
            return dict(getattr(
                handler, "admission_controllers", None) or {})
    except Exception:
        return {}


def capacity_report(handler: Any, runtime: Any = None) -> Dict[str, Any]:
    """Build the per-target capacity report for a running deployment.

    The authority's view is read through the runtime's client, so the
    report describes the authority this deployment actually uses. An
    unreachable authority is reported as unavailable: it is never read
    as "no limits".
    """
    active_controllers, mode, client = _serving_snapshot(
        handler, runtime_override=runtime)
    mode = str(mode or "python").lower()
    view = None
    unavailable = ""
    if mode == "go":
        try:
            if client is None:
                raise RuntimeError("no authority client")
            view = client.capacity()
            if not view:
                unavailable = ("the authority did not answer with a "
                               "capacity view")
        except Exception as exc:
            unavailable = str(getattr(exc, "code", type(exc).__name__))
    report = inspect_capacity(controllers=active_controllers,
                              authority_view=view,
                              mode=mode)
    if unavailable:
        report["authority"]["unavailable"] = unavailable
    return report
