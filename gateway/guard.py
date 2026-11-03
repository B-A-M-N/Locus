"""Adapter to the shared `runaway_guard` package (optional).

Extracted from the original gateway monolith. Owns *discovery* of the runaway_guard
runtime and the module-level handles (``_RG`` availability sentinel, the bridge /
config / budget / policy classes, and the ``GUARD_ENABLED`` flag). This is a LEAF
module: it depends only on stdlib, so transport / streaming may import from it
without a cycle.

The two *usage* helpers that translate ``GatewayConfig`` into guard objects
(``_guard_budget`` and ``_make_guard_bridge``) deliberately stay in the entrypoint module:
they read the re-exported handles from the gateway module namespace, which is the
contract the ``test_locus_stub_runaway`` characterization suite monkeypatches.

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


def _gateway_env(name: str, default: str = "") -> str:
    """Canonical-first environment read kept stdlib-only for guard discovery."""
    if name.startswith("LOCUS_"):
        canonical = name
    else:
        canonical = "LOCUS_" + name
    if canonical in os.environ:
        return os.environ[canonical]
    suffix = canonical[len("LOCUS_"):]
    return os.environ.get("FI_GW_" + suffix,
                          os.environ.get("FI_GATEWAY_" + suffix, default))


def _load_runaway_guard():
    global _RG_SOURCE
    import importlib
    import importlib.util
    # This adapter lives at <repo>/gateway/guard.py, one level below the repo root
    # where the original launcher used to sit. Anchor ``here`` to the repo root so the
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


class GuardUnavailableError(Exception):
    """A REQUIRED guard is unavailable.

    Raised by `ensure_guard_available` when the deployment requires the
    shared runaway guard but it could not be loaded. Carries `status` and
    `code` so the HTTP/startup layer can map the failure without string
    matching. A required guard that cannot load must fail LOUDLY here —
    never silently disappear into the legacy fallback.
    """

    status = 500
    code = "guard_unavailable"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


#: Explicit opt-in that makes the shared guard REQUIRED: when the
#: environment variable ``FI_GW_REQUIRE_GUARD`` is truthy
#: (``1``/``true``/``yes``/``on``), startup must call
#: `ensure_guard_available`, which raises `GuardUnavailableError` if the
#: guard could not be loaded. Default (unset/empty): the guard stays
#: optional and `guard_status` reports the fallback explicitly.
GUARD_REQUIRED_ENV_VAR = "LOCUS_REQUIRE_GUARD"

#: Optional digest pin for the qualified installed guard artifact. When
#: ``FI_GW_GUARD_DIGEST`` is set to a sha256 hex digest, startup (via
#: `ensure_guard_available`) refuses to run unless the loaded guard's
#: artifact file hashes to exactly that value. This binds a release to
#: the qualified installed guard build instead of whatever checkout copy
#: happens to be importable. Unset/empty: no pin is enforced and the
#: discovery behavior is unchanged.
GUARD_DIGEST_ENV_VAR = "LOCUS_GUARD_DIGEST"


def guard_required() -> bool:
    """Whether the operator explicitly required the shared guard."""
    return _gateway_env(GUARD_REQUIRED_ENV_VAR, "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


def _guard_artifact_path() -> "str | None":
    """Filesystem path of the loaded guard artifact, if determinable.

    `_RG_SOURCE` is ``"installed:<path>"``, ``"checkout:<path>"`` or
    ``"none"`` (see `_load_runaway_guard`). Returns the path portion or
    None when no artifact is loaded.
    """
    source = _RG_SOURCE or ""
    if source.startswith(("installed:", "checkout:")):
        path = source.split(":", 1)[1].strip()
        return path or None
    return None


def guard_source_digest() -> "str | None":
    """sha256 hex digest of the loaded guard artifact.

    Covers the artifact file itself (installed distribution) or every
    ``*.py`` file under the artifact directory (checkout discovery),
    hashed in sorted relative-path order — never the gateway source
    tree. Returns None when no guard artifact is loaded or its content
    cannot be read. Used to pin a release to the qualified guard build
    (see ``FI_GW_GUARD_DIGEST``); a dirty checkout therefore never
    matches a pin taken from the qualified build.
    """
    import hashlib

    path = _guard_artifact_path()
    if not path:
        return None
    try:
        digest = hashlib.sha256()
        if os.path.isdir(path):
            names = []
            for root, dirs, files in os.walk(path):
                dirs[:] = sorted(
                    d for d in dirs if d != "__pycache__")
                for name in files:
                    if name.endswith(".py"):
                        names.append(os.path.join(root, name))
            if not names:
                return None
            for full in sorted(names):
                rel = os.path.relpath(full, path)
                digest.update(rel.encode("utf-8"))
                digest.update(b"\x00")
                with open(full, "rb") as handle:
                    digest.update(handle.read())
                digest.update(b"\x00")
        else:
            with open(path, "rb") as handle:
                digest.update(handle.read())
        return digest.hexdigest()
    except OSError:
        return None


def guard_status() -> dict:
    """Explicit availability record for the shared guard. Never silent.

    Returns a dict with ``enabled`` (the `GUARD_ENABLED` sentinel),
    ``required`` (the operator opt-in), ``source`` (where the guard was
    discovered, or ``"none"``), ``digest`` (sha256 of the loaded guard
    artifact file, or None), ``degraded`` (True when the gateway runs
    WITHOUT the guard) and a human-readable ``detail``. When the guard is
    unavailable the record says so outright — including whether the
    deployment requires it — so an enabled-but-unavailable guard policy is
    always visible in diagnostics instead of silently missing.
    """
    if GUARD_ENABLED:
        return {
            "enabled": True,
            "required": guard_required(),
            "source": _RG_SOURCE,
            "digest": guard_source_digest(),
            "degraded": False,
            "detail": f"shared runaway guard active ({_RG_SOURCE})",
        }
    required = guard_required()
    return {
        "enabled": False,
        "required": required,
        "source": _RG_SOURCE,
        "digest": None,
        "degraded": True,
        "detail": (
            "shared runaway guard is REQUIRED by "
            f"{GUARD_REQUIRED_ENV_VAR} but could not be loaded; the "
            "gateway must refuse to start (see ensure_guard_available)"
            if required
            else "shared runaway guard unavailable; gateway uses its "
            "legacy inline classification path"
        ),
    }


def ensure_guard_available(required: bool | None = None) -> dict:
    """Fail loudly when a required guard cannot be loaded.

    When `required` is None the operator opt-in (`guard_required()`) is
    used; pass True/False explicitly to override it (tests, embedding).
    Raises `GuardUnavailableError` if the guard is required but
    `GUARD_ENABLED` is False. Otherwise returns the explicit
    `guard_status()` record — including the degraded record when the guard
    is merely optional — so callers always handle an explicit value.

    Independent of `required`, a ``FI_GW_GUARD_DIGEST`` pin is enforced
    whenever it is set: the loaded guard artifact must hash to exactly
    that sha256 hex digest, otherwise startup is refused. A pin with no
    loadable guard also fails — a pinned release never runs unguarded or
    against an unqualified guard build.
    """
    need = guard_required() if required is None else required
    status = guard_status()
    if need and not GUARD_ENABLED:
        raise GuardUnavailableError(
            "shared runaway guard is required "
            f"({GUARD_REQUIRED_ENV_VAR} is set) but could not be loaded "
            f"(source={_RG_SOURCE}); refusing to run without the required "
            "guard"
        )
    expected = _gateway_env(GUARD_DIGEST_ENV_VAR, "").strip().lower()
    if expected:
        actual = status.get("digest")
        if not GUARD_ENABLED or not actual:
            raise GuardUnavailableError(
                f"guard artifact pin {GUARD_DIGEST_ENV_VAR} is set but no "
                f"guard artifact is loaded (source={_RG_SOURCE}); refusing "
                "to run a pinned release without its guard"
            )
        if actual.lower() != expected:
            raise GuardUnavailableError(
                f"loaded guard artifact digest {actual} does not match "
                f"pinned {GUARD_DIGEST_ENV_VAR}; refusing to run against "
                "an unqualified guard build"
            )
    return status
