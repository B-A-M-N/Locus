"""Fast regression for the installed-wheel smoke credential fixture.

The P2 release-gate failure (installed-wheel-smoke) was a FIXTURE bug, not
a gateway bug: after gateway commit ``a55fbae`` made caller-credential
passthrough fail closed by default, every smoke case that built a
``Gateway`` without a credential manager (and without scrubbed env keys)
could not dispatch. This test does NOT build a wheel; it inspects
``ops/smoke_installed.py`` directly and proves two things:

1. Every ``@check``-decorated case that dispatches to the loopback
   upstream provisions a usable credential for ``("freeinference",
   "freeinference")`` -- either an explicitly passed credential manager
   (the shared ``_freeinference_manager`` helper or a case-local manager)
   or, for the generation-pinning case, its own env-var API key.
2. The shared helper's real code (extracted from the smoke module) yields
   a credential that the gateway's own resolution API can lease and
   reveal -- i.e. it genuinely authorizes a dispatch.

This deliberately fails on the pre-fix smoke file (where seven cases built
``Gateway(up.url)`` with no manager and no env key) and passes once every
dispatching case provisions a credential.
"""

import ast
import pathlib
import textwrap

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[3]
SMOKE = _ROOT / "ops" / "smoke_installed.py"

# Cases that legitimately drive the environment-variable API-key path
# (set their own FI_GW_*/LOCUS_*_API_KEY) and therefore need no manager.
_ENV_CREDENTIAL_CASES = frozenset({
    "8-generation-pinning-across-env-change",
})


@pytest.fixture(autouse=True)
def _ensure_smoke_source_present():
    assert SMOKE.is_file(), "ops/smoke_installed.py is missing under %s" % _ROOT


def _source():
    return SMOKE.read_text(encoding="utf-8")


def _tree():
    return ast.parse(_source(), str(SMOKE))


def _check_cases(tree):
    """Map check name -> FunctionDef for every @check('...') case."""
    cases = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef):
            continue
        for deco in node.decorator_list:
            if (isinstance(deco, ast.Call)
                    and isinstance(deco.func, ast.Name)
                    and deco.func.id == "check"
                    and deco.args
                    and isinstance(deco.args[0], ast.Constant)):
                cases[deco.args[0].value] = node
    return cases


def _gateway_calls(fn):
    """Yield every ``Gateway(...)`` call node inside a case function."""
    for node in ast.walk(fn):
        if (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "Gateway"):
            yield node


def _call_passes_manager(call):
    return any(kw.arg == "manager" for kw in call.keywords)


def _case_provisions_env_apikey(fn):
    """True when the case assigns/reads an ``os.environ[...]`` API key."""
    for node in ast.walk(fn):
        if (isinstance(node, ast.Subscript)
                and isinstance(node.value, ast.Attribute)
                and isinstance(node.value.value, ast.Name)
                and node.value.value.id == "os"
                and node.value.attr == "environ"
                and isinstance(node.slice, ast.Constant)
                and isinstance(node.slice.value, str)
                and "API_KEY" in node.slice.value):
            return True
    return False


def _find_helper(tree):
    return next((n for n in tree.body
                 if isinstance(n, ast.FunctionDef)
                 and n.name == "_freeinference_manager"), None)


def _module_str_const(tree, name):
    for node in tree.body:
        if (isinstance(node, ast.Assign)
                and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
                and any(isinstance(t, ast.Name) and t.id == name
                        for t in node.targets)):
            return node.value.value
    return None


def test_shared_manager_helper_is_defined():
    """The fixture must share one credential helper, not paste 3 lines N times."""
    helper = _find_helper(_tree())
    assert helper is not None, (
        "the shared _freeinference_manager helper is missing; without it "
        "dispatching cases have no managed credential and fail closed "
        "(ManagedCredentialUnavailable -> HTTP 500)")


def test_every_dispatching_case_provisions_a_credential():
    """Every @check case that builds a Gateway must have a usable credential."""
    cases = _check_cases(_tree())
    assert cases, "no @check cases were discovered"
    dispatching_without_credential = []
    for name, fn in cases.items():
        calls = list(_gateway_calls(fn))
        if not calls:
            continue  # non-dispatching case (none exist, but be defensive)
        if name in _ENV_CREDENTIAL_CASES or _case_provisions_env_apikey(fn):
            continue  # provides its own env-var API key
        for call in calls:
            if not _call_passes_manager(call):
                dispatching_without_credential.append(
                    "%s (Gateway call at line %d passes no manager)"
                    % (name, call.lineno))
    assert not dispatching_without_credential, (
        "these smoke cases dispatch to the upstream but supply no managed "
        "credential, so they fail closed on the strict credential path:\n  "
        "\n  ".join(dispatching_without_credential))


def test_shared_helper_yields_a_dispatch_authorizing_credential():
    """Exercise the real helper code: it must register a leasable credential."""
    tree = _tree()
    helper = _find_helper(tree)
    assert helper is not None, "shared helper missing"
    upstream = _module_str_const(tree, "UPSTREAM_SECRET")
    assert upstream, "UPSTREAM_SECRET constant not read from the smoke module"

    from gateway.credentials.manager import CredentialManager
    from gateway.credentials.store import MemoryCredentialStore

    namespace = {
        "CredentialManager": CredentialManager,
        "MemoryCredentialStore": MemoryCredentialStore,
        "UPSTREAM_SECRET": upstream,
    }
    source = textwrap.dedent(ast.get_source_segment(_source(), helper) or "")
    exec(source, namespace)  # noqa: S102 -- exec the module's own helper code
    make = namespace["_freeinference_manager"]
    manager = make()

    # Same resolution the gateway uses is reachable: lease_for_target.
    lease = manager.lease_for_target("freeinference", "freeinference")
    assert lease is not None, (
        "the helper registered no credential for (freeinference, "
        "freeinference) that the gateway resolution layer can lease")
    try:
        assert lease.secret().reveal() == upstream, (
            "leaked secret does not match the registered upstream secret")
    finally:
        try:
            lease.release()
        except Exception:
            pass
    record = manager.select("freeinference", "freeinference")
    assert record is not None and record.credential_id, (
        "helper registered a record that select() cannot yield")