"""End-to-end qualification of the capacity inspector against the REAL sidecar.

The inspector's Go-serving path -- "the sidecar enforces the caps, the
report reads them there" -- has only ever been exercised against
SCRIPTED authority views. A scripted view proves the projection reads
the shape it expects; it cannot prove that the REAL binary produces
that shape, that the caps the report names are the caps the authority
ENFORCES, or that an authority which cannot be reached is reported as
unavailable rather than as "no limits".

This file qualifies the inspector against the real ``concurrencyd``:

1. the real binary is built and started on private paths;
2. a policy with installed caps is published through the REAL operator
   client;
3. the capacity view is read through the REAL worker client;
4. the REAL inspector projects that view over a REAL admission
   controller, and the report names the authority's limits;
5. a request beyond the reported limit is refused BY THE AUTHORITY, so
   the number the report shows is the number that binds.

Everything runs under a temporary directory on private paths: no unit is
installed, no service account is provisioned, no live provider traffic
is sent, and nothing outside the temporary directory is touched.

The harness lives in ``ops/capacity_qualification.py``, which is also
what collects the report as RELEASE EVIDENCE. One owner: the report
this suite proves and the report a release attests are produced the
same way.
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if os.path.join(ROOT, "ops") not in sys.path:
    sys.path.insert(0, os.path.join(ROOT, "ops"))

import capacity_qualification as qualification  # noqa: E402

from gateway.capacity_inspector import inspect_capacity  # noqa: E402
from gateway.runtime.capacity_report import capacity_report  # noqa: E402


# The canonical target identity the authority keys its target caps by:
# provider:account:environment:model:endpoint.
TARGET = qualification.TARGET
MODEL = qualification.MODEL

# The limits this qualification publishes. The TARGET cap is the narrow
# one, so the report must name it as the limit in force.
TARGET_CAP = qualification.TARGET_CAP
PROVIDER_CAP = qualification.PROVIDER_CAP
GATEWAY_CAP = qualification.GATEWAY_CAP
MODEL_CAP = qualification.MODEL_CAP


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------

def _publish(sidecar, snapshot: dict) -> dict:
    """Install a policy through the REAL operator client."""
    return qualification.publish(sidecar, snapshot)


def _snapshot(target_cap=None) -> dict:
    """The policy image the gateway publishes to the authority."""
    if target_cap is None:
        target_cap = TARGET_CAP
    return qualification.snapshot(target_cap)


def _worker(sidecar):
    """The REAL worker-role client the runtime would serve with."""
    return qualification.worker(sidecar)


def _controller():
    """A real admission controller that knows the target."""
    return qualification.controller()


def _row(report: dict, target_key: str = TARGET) -> dict:
    """The report's row for one target."""
    return qualification.row(report, target_key)


@pytest.fixture(scope="module")
def sidecar_binary():
    tmpdir = tempfile.mkdtemp(prefix="locus-inspector-e2e-")
    binary = qualification.build_sidecar(tmpdir)
    if binary is None:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("the Go sidecar could not be built in this environment")
    try:
        yield binary
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


@pytest.fixture()
def sidecar(sidecar_binary, tmp_path):
    """A real sidecar on private paths, stopped when the case ends."""
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    running = qualification.Sidecar(sidecar_binary, sock, op_sock, state,
                                     extra_args=("--foreground-reserve", "0"))
    running.start()
    try:
        yield running
    finally:
        running.stop()


# ---------------------------------------------------------------------------
# The qualification
# ---------------------------------------------------------------------------

def test_the_real_binary_reports_the_installed_caps_the_inspector_reads(
        sidecar):
    """The real capacity view carries the caps the inspector reads.

    The inspector looks for ``installed_target_caps``,
    ``installed_provider_caps`` and ``gateway_capacity``. A scripted
    view can prove the inspector reads them; only the real binary can
    prove the binary REPORTS them.
    """
    _publish(sidecar, _snapshot())
    view = _worker(sidecar).capacity()
    assert view, "the real authority reported no capacity view"
    assert int(view.get("installed_target_caps", {}).get(TARGET, 0)
               or 0) == TARGET_CAP, view
    assert int(view.get("installed_provider_caps", {}).get("freeinference", 0)
               or 0) == PROVIDER_CAP, view
    assert int(view.get("gateway_capacity", 0) or 0) == GATEWAY_CAP, view


def test_the_report_names_the_authority_limit_not_the_controller_opinion(
        sidecar):
    """The limit in force is the AUTHORITY's, with the authority's source.

    The controller declares the model's own ceiling; the authority
    binds the target tighter. The report must name the authority's
    limit and say which scope binds it, because the controller's
    opinion is not what the sidecar enforces.
    """
    _publish(sidecar, _snapshot())
    view = _worker(sidecar).capacity()
    controller = _controller()
    report = inspect_capacity(controllers={"staging": controller},
                              authority_view=view, mode="go")
    row = _row(report)
    # The controller's declared ceiling is still the CONFIGURED limit:
    # the provider limit (5) is narrower than the model's (8).
    assert row["configured_limit"] == PROVIDER_CAP, row
    assert row["configured_source"], row
    # The QUALIFIED and EFFECTIVE limits are the authority's.
    assert row["qualified_limit"] == TARGET_CAP, row
    assert row["qualified_source"] == "authority_installed_target_cap", row
    assert row["effective_limit"] == TARGET_CAP, row
    assert row["effective_source"] == "target_cap", row
    assert row["authority_enforced"] is True, row
    assert "target_cap" in row["adjustment_reason"], row


def test_the_limit_the_report_shows_is_the_limit_the_authority_enforces(
        sidecar):
    """The reported number BINDS: the authority refuses beyond it.

    A report that named a limit the authority does not enforce would
    be worse than no report. This case admits up to the reported limit
    and proves the next request is refused BY THE AUTHORITY.
    """
    _publish(sidecar, _snapshot())
    worker = _worker(sidecar)
    report = inspect_capacity(controllers={"staging": _controller()},
                              authority_view=worker.capacity(), mode="go")
    limit = _row(report)["effective_limit"]
    assert limit == TARGET_CAP, report

    for index in range(limit):
        acquired = worker.acquire(qualification.request("e2e-%d" % index,
                                                         "a%d" % index,
                                                         "k%d" % index))
        assert acquired.verdict == "admitted", acquired
    refused = worker.acquire(
        qualification.request("e2e-over", "a-over", "k-over"))
    # The authority does not grant beyond the reported limit. It queues
    # the request instead of refusing it outright, and the queue entry
    # holds no capacity of its own.
    assert refused.verdict == "queued", refused
    assert str(refused.reason).upper() == "CAPACITY_EXHAUSTED", refused
    assert not refused.ticket.reservation_id, refused
    # The TARGET scope is what stopped it: the provider scope still had
    # room, so the target cap -- the limit the report named -- binds.
    view = worker.capacity()
    assert int((view.get("by_provider") or {}).get("freeinference", 0)
               or 0) == limit, view


def test_the_report_through_its_owner_reads_the_real_authority(
        sidecar, monkeypatch):
    """The whole path: real binary, real client, real owner, real report.

    The owner reads the authority's view through the runtime's own
    client -- the client the runtime serves with. This case proves the
    OWNER (the module the operator surfaces read) reports the real
    authority's limits, not just the projection underneath it.
    """
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _publish(sidecar, _snapshot())
    client = _worker(sidecar)

    class _Runtime:
        go_capacity_client = client

    class _Handler:
        admission_controllers = {"staging": _controller()}
        _runtime_publication_lock = threading.RLock()
        runtime = _Runtime()

    report = capacity_report(_Handler())
    row = _row(report)
    assert report.get("authority", {}).get("unavailable", "") == "", report
    assert row["effective_limit"] == TARGET_CAP, row
    assert row["effective_source"] == "target_cap", row
    assert row["qualified_limit"] == TARGET_CAP, row


def test_the_operator_endpoint_serves_the_real_authority_limits(
        sidecar, monkeypatch):
    """The last hop: the operator's HTTP surface, from the real authority.

    The endpoint is what the dashboard and the operator read. It must
    serve the real authority's limits -- through the real client and the
    real owner -- not an empty or an advisory report.
    """
    import http.client
    import json

    from fi_gateway import BoundedThreadingHTTPServer, GatewayConfig, GatewayHandler

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _publish(sidecar, _snapshot())
    client = _worker(sidecar)

    class _Runtime:
        go_capacity_client = client

    saved = {name: getattr(GatewayHandler, name, None)
             for name in ("config", "admission_controller",
                          "admission_controllers", "runtime")}
    status = 0
    body = b""
    try:
        GatewayHandler.config = GatewayConfig(status_api_key="e2e-secret")
        GatewayHandler.admission_controller = _controller()
        GatewayHandler.admission_controllers = {"staging": _controller()}
        GatewayHandler.runtime = _Runtime()
        server = BoundedThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler,
                                            max_workers=2)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            connection = http.client.HTTPConnection(
                "127.0.0.1", server.server_address[1], timeout=5)
            connection.request("GET", "/__locus_gateway_capacity",
                               headers={
                                   "Accept": "application/json",
                                   "X-Locus-Gateway-Status-Key": "e2e-secret",
                               })
            response = connection.getresponse()
            status = response.status
            body = response.read()
            connection.close()
        finally:
            server.shutdown()
            server.server_close()
    finally:
        for name, value in saved.items():
            setattr(GatewayHandler, name, value)

    assert status == 200, (status, body[:200])
    payload = json.loads(body)
    row = _row(payload)
    assert row["effective_limit"] == TARGET_CAP, row
    assert row["effective_source"] == "target_cap", row
    assert row["qualified_limit"] == TARGET_CAP, row
    assert payload.get("authority", {}).get("unavailable", "") == "", payload


def test_an_authority_that_cannot_be_reached_is_reported_as_unavailable(
        sidecar):
    """A dead authority is UNAVAILABLE, never "no limits".

    An unreachable authority proves nothing about the limits in force.
    The report must say that the authority did not report, and must not
    fall back to the controller's advisory limit.
    """
    _publish(sidecar, _snapshot())
    client = _worker(sidecar)
    assert client.capacity(), "the authority answered before it was stopped"
    sidecar.stop()
    view = client.capacity()
    assert not view, "a dead authority must not answer with caps"
    report = inspect_capacity(controllers={"staging": _controller()},
                              authority_view=view, mode="go")
    row = _row(report)
    assert row["effective_limit"] is None, row
    assert row["effective_source"] == "authority_unavailable", row
    assert row["qualified_source"] == "authority_unavailable", row
    assert "did not report" in row["adjustment_reason"], row


def test_the_collector_refuses_to_write_an_unattached_measurement(tmp_path):
    """A measurement that cannot name a commit is not written at all.

    The collector resolves the candidate BEFORE it measures, so an
    unresolvable HEAD fails immediately -- loudly, and without a
    sidecar ever being built. An unattached measurement says nothing
    about the commit it is filed under, so it must not be written.
    """
    import subprocess

    repo = tmp_path / "no-commits"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    with pytest.raises(RuntimeError) as excinfo:
        qualification.evidence(repo=str(repo))
    assert "could not be resolved" in str(excinfo.value), excinfo.value


def test_the_real_report_is_attested_and_verified_as_release_evidence(
        sidecar, tmp_path):
    """The REAL report goes into an attestation and comes back verified.

    The release evidence is the same report this suite proves: the
    qualification that produces it and the collector that records it
    are one path. So the loop that matters is the whole one -- the real
    report, sealed as evidence, attached to a candidate, and verified
    against it.

    Needs a GIT REPOSITORY: an attestation is detached from the tree it
    names, so it is generated against a commit. The candidate and
    endurance profiles run this suite inside the frozen source snapshot,
    which has no repository -- there the OUTER release flow performs
    exactly this loop against the real repository instead.
    """
    import subprocess
    import sys

    import subprocess

    import pytest

    import release_manifest_lib as rmlib

    # The attestation is detached from the tree it names, so it is
    # generated against a commit whose tree IS the tree the suite runs
    # in. The candidate and endurance profiles run this suite inside the
    # frozen source snapshot, whose repository is a synthetic EMPTY
    # commit ("Frozen candidate baseline") provided for packaging checks:
    # it attests an empty tree, so the verifier would refuse it, and a
    # snapshot nested under a checkout must not borrow the checkout's
    # HEAD either. There the OUTER release flow performs exactly this
    # loop against the real repository instead.
    probe = subprocess.run(
        ["git", "-C", ROOT, "cat-file", "-e", "HEAD:ops/qualify.py"],
        capture_output=True, text=True)
    if probe.returncode != 0:
        pytest.skip("needs a git repository whose HEAD tree is the tree "
                    "this suite runs in; the frozen source snapshot has "
                    "only a synthetic empty commit, and the release flow "
                    "performs this loop against the real repository")

    commit = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"],
                            capture_output=True, text=True, check=True
                            ).stdout.strip()
    tree = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD^{tree}"],
                          capture_output=True, text=True, check=True
                          ).stdout.strip()

    _publish(sidecar, _snapshot())
    report = qualification.owner_report(sidecar)
    assert not rmlib.capacity_report_problems(report), report

    item = rmlib.seal_evidence(rmlib.capacity_report_evidence(
        report, observed_commit=commit, observed_tree=tree))
    assert item["digest"] == rmlib.evidence_digest(item), item
    assert not rmlib.evidence_secret_paths(item), item
    assert not rmlib.evidence_problems(item, ROOT, commit), item

    # The collector WRITES the evidence file, so the format the
    # generator reads has one owner.
    evidence_path = qualification.write_evidence(
        str(tmp_path / "evidence.json"), item)

    attestation = str(tmp_path / "attestation.json")
    generated = subprocess.run(
        [sys.executable, os.path.join(ROOT, "ops", "make_release_manifest.py"),
         "--commit", commit, "--output", attestation, "--repo", ROOT,
         "--capacity-evidence", evidence_path, "--allow-dirty"],
        capture_output=True, text=True, cwd=ROOT, check=False)
    assert generated.returncode == 0, generated.stdout + generated.stderr

    verified = subprocess.run(
        [sys.executable, os.path.join(ROOT, "ops", "verify_release_manifest.py"),
         attestation, "--expect-commit", commit, "--repo", ROOT,
         "--require-capacity-evidence"],
        capture_output=True, text=True, cwd=ROOT, check=False)
    assert verified.returncode == 0, verified.stdout + verified.stderr
    assert "capacity reports: 1" in verified.stdout, verified.stdout
