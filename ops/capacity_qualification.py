#!/usr/bin/env python3
"""Qualify the capacity inspector against the REAL Go sidecar.

ONE owner for the qualification. The release-evidence collector and the
regression test both run THIS, so the report a release attests and the
report the suite proves are produced the same way -- there is no second
qualification path that could drift from the first.

The qualification:

1. builds the real ``concurrencyd`` binary;
2. starts it on PRIVATE paths with a durable ledger and both sockets;
3. publishes a policy with installed caps through the REAL operator
   client;
4. reads the capacity view through the REAL worker client;
5. assembles the report through the REAL owner -- the module the
   operator's control socket and UI read.

Everything runs under a temporary directory on private paths: no unit is
installed, no service account is provisioned, no live provider traffic
is sent, and nothing outside the temporary directory is touched.

The report this produces is what the release attestation carries as
evidence, so it is the report the operator actually sees: the limit in
force per provider target, and the owner that declared it.

Usage:

    python3 ops/capacity_qualification.py --output /path/evidence.json
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Optional
from urllib.parse import urlsplit

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
if os.path.dirname(os.path.abspath(__file__)) not in sys.path:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import release_manifest_lib as rmlib  # noqa: E402

from gateway.admission import AdmissionController  # noqa: E402
from gateway.config import GatewayConfig  # noqa: E402
from gateway.config_routes import RouteContext  # noqa: E402
from gateway.router.target_identity import (  # noqa: E402
    TargetIdentity,
    parse_target_identity,
    serialize_target_identity,
)
from gateway.routing import canonical_model_id, endpoint_id_from_url  # noqa: E402
from gateway.runtime.capacity_authority import CapacityRequest  # noqa: E402
from gateway.runtime.capacity_report import capacity_report  # noqa: E402
from gateway.runtime.composition_go import build_capacity_policy_snapshot  # noqa: E402
from gateway.runtime.go_capacity_client import GoCapacityAuthority  # noqa: E402
from gateway.runtime.go_operator_client import GoOperatorAuthority  # noqa: E402


#: The canonical target identity the authority keys its target caps by:
#: provider:account:environment:model:endpoint.
#:
#: ONE identity, declared once. The fixture's admission controller is built
#: to SERVE this identity, so the report names the same target the policy
#: published and the capacity request asked for. A controller built from the
#: primary route while the target key names a staging account describes a
#: target that does not exist, and its report mixes two identities.
PROVIDER = "freeinference"
ENVIRONMENT = "staging"
ACCOUNT = "staging"
MODEL = "deepseek-v4.1-flash"
#: The forwarded path the canonical target names.
ENDPOINT = "/v1/chat/completions"
#: The upstream the staging environment serves. Synthetic on purpose: the
#: qualification sends no provider traffic, and the reserved host can never
#: resolve.
UPSTREAM = "https://staging.freeinference.invalid" + ENDPOINT
#: The canonical target key, derived from the identity above.
TARGET = serialize_target_identity(TargetIdentity(
    provider=PROVIDER,
    account=ACCOUNT,
    environment=ENVIRONMENT,
    model=MODEL,
    endpoint=ENDPOINT,
))

#: The limits this qualification publishes. The TARGET cap is the
#: narrow one, so the report must name it as the limit in force.
TARGET_CAP = 2
PROVIDER_CAP = 5
GATEWAY_CAP = 8
MODEL_CAP = 8


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------

def resolve_qualification_toolchain() -> dict[str, Any]:
    """Resolve and record Python + Go qualification toolchains deterministically (LOC-R32-022)."""
    go_bin = shutil.which("go")
    if not go_bin:
        for candidate in ("/usr/local/go/bin/go", os.path.expanduser("~/go/bin/go")):
            if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
                go_bin = candidate
                break
    go_version = ""
    if go_bin:
        try:
            proc = subprocess.run(
                [go_bin, "version"], capture_output=True, text=True, timeout=10
            )
            if proc.returncode == 0:
                go_version = proc.stdout.strip()
        except Exception:
            go_version = ""
    return {
        "python_executable": sys.executable,
        "python_version": sys.version.split()[0],
        "go_executable": go_bin or "",
        "go_version": go_version,
        "go_available": bool(go_bin and go_version),
    }


def build_sidecar(tmpdir: str) -> Optional[str]:
    """Build the real concurrencyd binary, or return None.

    None means the environment cannot run the qualification (no Go
    toolchain, or no Go source tree). The caller reports that as
    "not qualified here" rather than as a pass.
    """
    src = os.path.join(ROOT, "concurrency")
    toolchain = resolve_qualification_toolchain()
    go_bin = toolchain["go_executable"]
    if not os.path.isdir(src) or not go_bin:
        return None
    out = os.path.join(tmpdir, "concurrencyd")
    env = dict(os.environ)
    env.setdefault("GOCACHE", os.path.join(tmpdir, "gocache"))
    try:
        proc = subprocess.run([go_bin, "build", "-o", out, "./cmd/concurrencyd"],
                              cwd=src, env=env, capture_output=True,
                              text=True, timeout=600)
    except Exception:
        return None
    return out if proc.returncode == 0 else None


def wait_for_socket(path: str, timeout_s: float = 30.0) -> None:
    """Wait until the sidecar listens on ``path``."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            conn.settimeout(0.5)
            conn.connect(path)
            conn.close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError("the sidecar never listened on %s" % path)


class Sidecar:
    """A real sidecar with a durable ledger and BOTH sockets."""

    def __init__(self, binary: str, worker_sock: str, operator_sock: str,
                 state_dir: str, gateway_capacity: int = GATEWAY_CAP,
                 extra_args=()) -> None:
        self.binary = binary
        self.worker_sock = worker_sock
        self.operator_sock = operator_sock
        self.state_dir = state_dir
        os.makedirs(state_dir, exist_ok=True)
        # The durable state directory must be PRIVATE.
        os.chmod(state_dir, 0o700)
        self.args = [binary, "--durable", "--state-dir", state_dir,
                     "--ledger-path", os.path.join(state_dir, "wal"),
                     "--socket", worker_sock,
                     "--operator-socket", operator_sock,
                     "--gateway-capacity", str(gateway_capacity),
                     "--allow-inferred-operators"]
        self.args.extend(extra_args)
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        self.proc = subprocess.Popen(
            self.args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True)
        wait_for_socket(self.worker_sock)
        wait_for_socket(self.operator_sock)

    def stop(self, sig=signal.SIGTERM) -> None:
        if self.proc is None or self.proc.poll() is not None:
            return
        self.proc.send_signal(sig)
        try:
            self.proc.wait(timeout=15)
        except Exception:
            self.proc.kill()
            self.proc.wait(timeout=10)


def config() -> GatewayConfig:
    """The gateway configuration the qualification serves under.

    The staging environment is declared here, so the CONFIGURATION owns the
    route the controller serves. An environment that exists only inside the
    controller would not be a route the deployment exposes, and the report
    would name a target no route serves.
    """
    return GatewayConfig(
        provider_id=PROVIDER,
        upstreams={ENVIRONMENT: UPSTREAM},
        environment_providers={ENVIRONMENT: PROVIDER},
        max_concurrent_global=GATEWAY_CAP,
        max_concurrent_per_model=MODEL_CAP,
        model_max_concurrent=MODEL_CAP,
        provider_limits={PROVIDER: PROVIDER_CAP},
        adaptive_recovery_interval_seconds=0.0,
        log_enabled=False,
    )


def route() -> RouteContext:
    """The route the canonical target is served on."""
    return RouteContext(environment=ENVIRONMENT, upstream_root=UPSTREAM,
                        forwarded_path=ENDPOINT)


def controller() -> AdmissionController:
    """A real admission controller that SERVES the canonical target."""
    built = AdmissionController(config(), route=route(), account=ACCOUNT)
    key = built._model_key(MODEL)
    built.reconcile_scope_targets({key: {TARGET}})
    return built


def snapshot(target_cap: Optional[int] = TARGET_CAP) -> dict:
    """The policy image the gateway publishes to the authority."""
    overrides = {"provider_caps": {PROVIDER: PROVIDER_CAP}}
    if target_cap is not None:
        overrides["target_caps"] = {TARGET: target_cap}
    return build_capacity_policy_snapshot(config(), overrides=overrides)


def request(logical: str, attempt: str, key: str) -> CapacityRequest:
    """A capacity request for the qualified target."""
    return CapacityRequest(
        logical_request_id=logical, attempt_id=attempt,
        attempt_kind="initial", client_id="cli", provider_id=PROVIDER,
        account_id=ACCOUNT, model_id=MODEL, workload_class="foreground",
        priority=1, idempotency_key=key, target_id=TARGET)


def publish(sidecar: Sidecar, policy: dict) -> dict:
    """Install a policy through the REAL operator client."""
    operator = GoOperatorAuthority(socket_path=sidecar.worker_sock,
                                   operator_socket_path=sidecar.operator_sock,
                                   timeout_s=10.0)
    return operator.publish_snapshot_policy(policy)


def worker(sidecar: Sidecar) -> GoCapacityAuthority:
    """The REAL worker-role client the runtime would serve with."""
    return GoCapacityAuthority(socket_path=sidecar.worker_sock,
                               operator_socket_path=sidecar.operator_sock,
                               timeout_s=10.0)


def row(report: dict, target_key: str = TARGET) -> dict:
    """The report's row for one target."""
    for entry in report.get("targets") or []:
        if entry.get("target_key") == target_key:
            return entry
    raise AssertionError("the report has no row for %r: %r"
                         % (target_key, report.get("targets")))


def assert_report_identity(report: dict, target_key: str = TARGET) -> None:
    """The report must describe the canonical target, not a mixture of two.

    The controller publishes its OWN identity for the target it serves: the
    provider, the account, the environment, the model and the endpoint
    identity of the upstream. The qualification's report is evidence about
    ONE target, so those fields must name the same target the policy
    published and the capacity request asked for. A row that says
    "freeinference / freeinference" while its target key says
    "freeinference / staging" describes a target that does not exist.

    The endpoint is compared at the granularity each side holds: the
    canonical identity names the FORWARDED PATH, while the controller
    publishes the endpoint identity -- the credential-free upstream URL.
    The path of that URL must be the canonical path, so both describe the
    same upstream.
    """
    entry = row(report, target_key)
    identity = parse_target_identity(target_key)
    expected = (
        ("provider_id", identity.provider),
        ("account_id", identity.account),
        ("environment", identity.environment),
        ("model", canonical_model_id(identity.model)),
    )
    for field, value in expected:
        if str(entry.get(field, "") or "") != value:
            raise AssertionError(
                "the report row's %s is %r, not the canonical %r: %r"
                % (field, entry.get(field), value, entry))
    endpoint = str(entry.get("endpoint", "") or "")
    if endpoint != endpoint_id_from_url(UPSTREAM):
        raise AssertionError(
            "the report row's endpoint is %r, not the canonical upstream %r: %r"
            % (endpoint, endpoint_id_from_url(UPSTREAM), entry))
    if urlsplit(endpoint).path.rstrip("/") != identity.endpoint.rstrip("/"):
        raise AssertionError(
            "the report row's endpoint path %r is not the canonical path %r: %r"
            % (urlsplit(endpoint).path, identity.endpoint, entry))


@contextlib.contextmanager
def go_authority_mode():
    """Serve under the Go authority for the duration of the block.

    The owner reads the serving mode from the environment, so the
    qualification says which authority it is reading: the Go one.
    This private single-process fixture explicitly names its operator
    identity mode so it cannot rely on the runtime's old implicit default.
    """
    previous = os.environ.get("LOCUS_CAPACITY_MODE")
    previous_operator_mode = os.environ.get("LOCUS_OPERATOR_IDENTITY_MODE")
    os.environ["LOCUS_CAPACITY_MODE"] = "go"
    os.environ["LOCUS_OPERATOR_IDENTITY_MODE"] = "single_identity"
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("LOCUS_CAPACITY_MODE", None)
        else:
            os.environ["LOCUS_CAPACITY_MODE"] = previous
        if previous_operator_mode is None:
            os.environ.pop("LOCUS_OPERATOR_IDENTITY_MODE", None)
        else:
            os.environ["LOCUS_OPERATOR_IDENTITY_MODE"] = previous_operator_mode


def owner_report(sidecar: Sidecar) -> dict:
    """The report as the OWNER assembles it, from the real authority.

    The owner is the module the operator's control socket and UI read.
    The qualification goes through it rather than calling the
    projection directly, so the evidence is the report an operator
    actually sees.
    """
    client = worker(sidecar)

    class _Runtime:
        go_capacity_client = client

    class _Handler:
        admission_controllers = {ACCOUNT: controller()}
        _runtime_publication_lock = threading.RLock()
        runtime = _Runtime()

    with go_authority_mode():
        return capacity_report(_Handler())


# ---------------------------------------------------------------------------
# The qualification
# ---------------------------------------------------------------------------

def qualify(tmpdir: Optional[str] = None) -> dict:
    """Run the qualification and return the inspector's report.

    Raises RuntimeError when the environment cannot run it (no Go
    toolchain). The report is empty only if the authority reported
    nothing, which is a FAILURE of the qualification, not a quiet pass.
    """
    workdir = tmpdir or tempfile.mkdtemp(prefix="locus-capacity-evidence-")
    owns_workdir = tmpdir is None
    try:
        binary = build_sidecar(workdir)
        if binary is None:
            raise RuntimeError(
                "the Go sidecar could not be built in this environment")
        state = os.path.join(workdir, "state")
        sidecar = Sidecar(binary,
                          os.path.join(workdir, "worker.sock"),
                          os.path.join(workdir, "operator.sock"),
                          state,
                          extra_args=("--foreground-reserve", "0"))
        sidecar.start()
        try:
            publish(sidecar, snapshot())
            report = owner_report(sidecar)
            assert_report_identity(report)
        finally:
            sidecar.stop()
    finally:
        if owns_workdir:
            shutil.rmtree(workdir, ignore_errors=True)
    if not report or not report.get("targets"):
        raise RuntimeError("the authority reported no capacity report")
    return report


def evidence(repo: str = ROOT) -> dict:
    """The release evidence for the capacity inspector's report.

    The evidence names the commit the qualification observed, so the
    verifier can tie the evidence to the candidate the attestation
    names. Evidence that cannot name a commit is not evidence of
    anything, so an unresolvable candidate is an error here rather than
    a quietly empty field.

    The candidate is resolved FIRST: a measurement that cannot be
    attached to a commit is not worth taking, and failing before the
    qualification runs keeps the failure cheap and loud.
    """
    try:
        commit = rmlib.resolve_commit(repo, "HEAD")
        tree = rmlib.commit_tree(repo, commit)
    except rmlib.GitError as exc:
        raise RuntimeError(
            "the candidate commit could not be resolved: %s" % exc)
    report = qualify()
    item = rmlib.capacity_report_evidence(report, observed_commit=commit,
                                          observed_tree=tree)
    return rmlib.seal_evidence(item)


def evidence_document(item: dict) -> dict:
    """The detached evidence file's document: a schema and its items.

    ONE writer for the file's shape. The generator reads exactly this
    document, so the format has one owner.
    """
    return {"schema": rmlib.EVIDENCE_SCHEMA, "evidence": [item]}


def write_evidence(path: str, item: dict) -> str:
    """Write one evidence item to a detached file, and return its path."""
    output = os.path.abspath(path)
    parent = os.path.dirname(output)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output, "w", encoding="utf-8") as handle:
        handle.write(json.dumps(evidence_document(item), sort_keys=True,
                                indent=1) + "\n")
    return output


def run_model_capacity_calibration(
    *,
    provider: str,
    account: str,
    model: str,
    approved_ceiling: int,
    stage_probe: Any,
    max_error_rate: float = 0.02,
    max_p95_ttft_ms: float = 5000.0,
    min_throughput_gain_ratio: float = 1.05,
) -> dict[str, Any]:
    """Bounded model-specific concurrency calibration (LOC-R27-06).

    Steps ``1 -> 2 -> ... -> approved_ceiling``, advancing ONLY when the
    preceding stage satisfies its latency, error, settlement, and useful
    throughput criteria. Never exceeds ``approved_ceiling`` and never
    automatically modifies production limits.
    """
    ceiling = max(1, int(approved_ceiling))
    stages: list[dict[str, Any]] = []
    best_concurrency = 1
    best_useful_tps = 0.0
    stop_reason = "reached_approved_ceiling"

    for concurrency in range(1, ceiling + 1):
        obs = dict(stage_probe(concurrency) or {})
        completed = int(obs.get("completed", 0) or 0)
        errors = int(obs.get("errors", 0) or 0)
        settled = int(obs.get("settled", completed) or 0)
        p95_ttft_ms = float(obs.get("p95_ttft_ms", 0.0) or 0.0)
        useful_tps = float(obs.get("useful_tps", 0.0) or 0.0)
        total = max(1, completed + errors)
        error_rate = errors / total
        settlement_ok = settled == completed and completed > 0
        latency_ok = p95_ttft_ms <= max_p95_ttft_ms
        error_ok = error_rate <= max_error_rate
        throughput_ok = (
            concurrency == 1
            or best_useful_tps <= 0.0
            or useful_tps >= best_useful_tps * min_throughput_gain_ratio
        )
        passed = settlement_ok and latency_ok and error_ok and throughput_ok

        stages.append({
            "concurrency": concurrency,
            "completed": completed,
            "errors": errors,
            "settled": settled,
            "error_rate": round(error_rate, 4),
            "p95_ttft_ms": round(p95_ttft_ms, 3),
            "useful_tps": round(useful_tps, 3),
            "passed": passed,
        })

        if not passed:
            stop_reason = (
                "settlement_mismatch" if not settlement_ok else
                "error_rate_exceeded" if not error_ok else
                "latency_exceeded" if not latency_ok else
                "throughput_plateau"
            )
            break

        if useful_tps >= best_useful_tps:
            best_useful_tps = useful_tps
            best_concurrency = concurrency

    return {
        "schema_version": 1,
        "provider": provider,
        "account": account,
        "model": model,
        "approved_ceiling": ceiling,
        "recommended_concurrency": best_concurrency,
        "best_useful_tps": round(best_useful_tps, 3),
        "stop_reason": stop_reason,
        "production_limits_modified": False,
        "stages": stages,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Qualify the capacity inspector against the real Go "
                    "sidecar and record the report as release evidence.")
    parser.add_argument(
        "--output", default=None,
        help="where to write the evidence (default: stdout)")
    parser.add_argument(
        "--repo", default=ROOT,
        help="the repository whose HEAD the evidence names "
             "(default: this checkout)")
    args = parser.parse_args(argv)

    try:
        item = evidence(os.path.abspath(args.repo))
    except Exception as exc:
        # A qualification that cannot run is NOT a pass, and it is not
        # a silent one either: the reason is printed and the exit
        # status is 2.
        print("cannot qualify the capacity inspector: %s: %s"
              % (type(exc).__name__, exc))
        return 2

    document = evidence_document(item)
    if args.output:
        output = write_evidence(args.output, item)
        print("evidence: %s" % output)
    else:
        print(json.dumps(document, sort_keys=True, indent=1))
    print("observed commit: %s" % item.get("observed_commit", ""))
    print("report targets: %d" % len((item.get("report") or {}).get("targets")
                                     or []))
    print("evidence digest: %s" % item.get("digest", ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
