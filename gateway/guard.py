"""Adapter to the shared `runaway_guard` package (optional).

Extracted byte-exact from ``fi_gateway.py``. Owns *discovery* of the runaway_guard
runtime and the module-level handles (``_RG`` availability sentinel, the bridge /
config / budget / policy classes, and the ``GUARD_ENABLED`` flag). This is a LEAF
module: it depends only on stdlib, so transport / streaming may import from it
without a cycle.

The two *usage* helpers that translate ``GatewayConfig`` into guard objects
(``_guard_budget`` and ``_make_guard_bridge``) deliberately stay in ``fi_gateway``:
they read the re-exported handles from the gateway module namespace, which is the
contract the ``test_fi_stub_runaway`` characterization suite monkeypatches.

Discovery order for the shared guard:
  1. ``RUNAWAY_GUARD_HOME`` (explicit override)
  2. a sibling ``runaway_guard`` checkout next to the repo root
  3. the repo root itself
  4. an INSTALLED ``runaway_guard`` distribution on ``sys.path``

The first three are the local development arrangement and keep both their
order and their precedence over the fourth.  The fourth is the deployment
contract: a pip-installed copy lives on ``sys.path`` and matches none of
the checkout paths, so without it a deployed distribution would silently
run with the shared guard disabled.
"""
import os
import sys


def _load_runaway_guard():
    global _RG_SOURCE
    import importlib
    import importlib.util
    # This adapter lives at <repo>/gateway/guard.py, one level below the repo root
    # where fi_gateway.py used to sit. Anchor ``here`` to the repo root so the
    # runaway_guard search candidates resolve to the exact same paths they did
    # before extraction (byte-exact discovery semantics, not byte-exact source).
    # dirname twice: gateway/ -> <repo>.
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidates = [
        os.environ.get("RUNAWAY_GUARD_HOME", ""),
        os.path.join(os.path.dirname(here), "runaway_guard"),
        here,
    ]
    for candidate in candidates:
        if not candidate:
            continue
        init = os.path.join(candidate, "runaway_guard", "__init__.py")
        if not os.path.isfile(init):
            init = os.path.join(candidate, "__init__.py")
            if not os.path.isfile(init):
                continue
            spec = importlib.util.spec_from_file_location(
                "runaway_guard", init,
                submodule_search_locations=[candidate])
        else:
            spec = importlib.util.spec_from_file_location(
                "runaway_guard", init,
                submodule_search_locations=[os.path.dirname(init)])
        if spec is None or spec.loader is None:
            continue
        module = importlib.util.module_from_spec(spec)
        sys.modules["runaway_guard"] = module
        try:
            spec.loader.exec_module(module)
        except Exception:
            sys.modules.pop("runaway_guard", None)
            continue
        _RG_SOURCE = "checkout:" + candidate
        return module
    # LAST candidate: an INSTALLED distribution.
    #
    # The checkout candidates above are the local development arrangement.
    # A pip-installed runaway_guard lives on sys.path and matches none of
    # them, so without this fallback a deployed distribution would run with
    # the shared guard disabled.  It is tried last so the existing local
    # resolution order and its precedence are unchanged.
    try:
        module = importlib.import_module("runaway_guard")
    except Exception:
        return None
    _RG_SOURCE = "installed:" + (getattr(module, "__file__", "") or "?")
    return module


# Where the shared guard was discovered: ``checkout:<path>``,
# ``installed:<path>`` or ``none``.  Diagnostics only; the gateway never
# changes behaviour based on it.
_RG_SOURCE = "none"

_RG = _load_runaway_guard()
_GuardBridge = None
if _RG is not None:
    # Subpackages are not attributes of the package until imported explicitly.
    import importlib as _importlib
    try:
        _rg_core = _importlib.import_module("runaway_guard.core")
        _rg_compat = _importlib.import_module("runaway_guard.compat")
        _GuardBridge = _rg_compat.GuardBridge
        _GuardConfig = _rg_core.GuardConfig
        _NoProgressBudget = _rg_core.NoProgressBudget
        _RetryPolicy = _rg_core.RetryPolicy
        _Effect = _rg_core.Effect
    except Exception:
        # The shared guard is optional. Without it the gateway keeps its
        # pre-existing behaviour rather than refusing to start.
        _RG = None
        _GuardBridge = None

#: True when the reusable guard is active. When False the gateway falls back to
#: its legacy inline classification path.
GUARD_ENABLED = _GuardBridge is not None
