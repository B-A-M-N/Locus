"""The recovering worker must CLAIM its restored reservations.

Under separate service identities the operator and the gateway worker
are DIFFERENT processes. A single Reconcile call binds the
reservation to the operator's connection, leaving the worker unable
to perform its owner-checked Release or RenewLease.

So the transfer is two phase: the WORKER claims (proving its identity
by its own connection), and the OPERATOR authorizes (naming the
claim). The claim id must therefore be produced by the WORKER's own
connection.

The gateway's startup path performs the WORKER half. The audit found
no gateway call site for it at all, so the recovery workflow was never
actually connected.

These tests pin:

* the startup path claims the worker's RESTORED reservations when the
  sidecar reports a pending recovery;
* it claims NOTHING when there is no pending recovery (a claim on every
  startup would create a recovery intent every time);
* the claim covers exactly the reservations the worker holds as
  restored liabilities -- not arbitrary ones;
* the report is content-free and never raises. It carries counts, the
  claim id, and the OPAQUE reservation ids the operator half has to
  name -- identifiers, never request content.
"""
from __future__ import annotations

from types import SimpleNamespace

from gateway.runtime import composition
from gateway.runtime.go_capacity_authority import GoTicket
from gateway.runtime.go_capacity_client import GoCapacityAuthority


class _FakeClient:
    """A client double exposing the worker's liability snapshot contract."""

    def __init__(self, recovery_pending: bool = True,
                 retained: int = 1, ticket_ids=("rsv-1",)) -> None:
        self._liabilities = []
        for rid in ticket_ids:
            self._liabilities.append({"reservation_id": rid})
        self._recovery_pending = recovery_pending
        self._retained = retained
        self.claims: list = []

    def snapshot(self):
        return SimpleNamespace(detail={
            "recovery_pending": self._recovery_pending,
            "retained": self._retained,
            "authority_instance_id": "inst-1",
            "authority_epoch": 3,
        })

    def claim_recovery(self, reservation_ids):
        self.claims.append(list(reservation_ids))
        return "claim-abc"

    def liability_snapshot(self):
        return list(self._liabilities)


def test_the_worker_claims_its_restored_reservations():
    client = _FakeClient(recovery_pending=True, retained=1,
                         ticket_ids=("rsv-1", "rsv-2"))
    ids = composition._restored_reservation_ids(client)
    assert sorted(ids) == ["rsv-1", "rsv-2"], (
        "the claim must cover the worker's restored liabilities; got %r" %
        ids)
    report = composition.claim_and_reconcile_recovered_reservations(
        client, ids)
    assert report["claim_id"] == "claim-abc", report
    assert report["claimed"] == 2, report
    assert client.claims == [["rsv-1", "rsv-2"]], (
        "the claim must name exactly the restored reservations; got %r" %
        client.claims)


def test_restored_reservation_ids_use_the_production_liability_owner():
    client = GoCapacityAuthority(socket_path="")
    assert client.restore_liability(
        "lr:attempt-1",
        GoTicket(logical_request_id="lr", attempt_id="attempt-1",
                 reservation_id="rsv-production", epoch=1,
                 verdict="admitted"))

    assert composition._restored_reservation_ids(client) == [
        "rsv-production"]


def test_no_claim_is_made_without_a_pending_recovery():
    client = _FakeClient(recovery_pending=False, retained=0)
    # The startup path checks the pending flag before claiming.
    detail = client.snapshot().detail
    assert not detail["recovery_pending"]
    # And the helper itself refuses an empty id list.
    report = composition.claim_and_reconcile_recovered_reservations(
        client, [])
    assert report["claim_id"] == "", report
    assert report["error"], (
        "claiming nothing must be reported as an error, never as a "
        "successful claim")
    assert client.claims == [], (
        "no claim may be sent when there is nothing to claim")


def test_a_failed_claim_is_reported_not_raised():
    class _Failing(_FakeClient):
        def claim_recovery(self, reservation_ids):
            raise RuntimeError("sidecar unreachable")

    client = _Failing()
    report = composition.claim_and_reconcile_recovered_reservations(
        client, ["rsv-1"])
    assert report["claim_id"] == "", report
    assert report["error"], (
        "a failed claim must be reported, not raised: the startup path "
        "must not fail because the sidecar is briefly unavailable")
    assert report["claimed"] == 0, report


def test_the_claim_report_is_content_free():
    client = _FakeClient(ticket_ids=("rsv-secret-1",))
    report = composition.claim_and_reconcile_recovered_reservations(
        client, ["rsv-secret-1"])
    # The report names counts and the claim id, and it carries the
    # OPAQUE reservation ids the OPERATOR half has to name -- so the
    # transfer set can never be wider than the worker's own claim.
    # They are identifiers, not request content.
    assert set(report.keys()) == {"claimed", "claim_id", "reconciled",
                                  "error", "reservation_ids"}, report
    assert report["reservation_ids"] == ["rsv-secret-1"], report
    # No request CONTENT may appear: no logical request id, provider,
    # account, model, credential or prompt material.
    blob = repr(report).lower()
    for leaked in ("lr:", "logical_request", "openai", "anthropic",
                   "credential", "api_key", "prompt"):
        assert leaked not in blob, report


def test_operator_reconcile_reads_claim_from_serving_runtime(monkeypatch):
    from gateway.runtime import recovery_control

    serving_runtime = SimpleNamespace(_go_recovery_claim=None)
    stale_runtime = SimpleNamespace(_go_recovery_claim={
        "reservation_ids": ["stale-reservation"], "claim_id": "stale-claim",
    })
    handler = SimpleNamespace(runtime=stale_runtime)
    monkeypatch.setattr(recovery_control, "_authority_client",
                        lambda _handler, runtime=None: None)
    owner = recovery_control.RecoveryControlOperations(
        handler, check_generation=lambda _expected: 7,
        durable_audit=lambda *_args, **_kwargs: True,
        runtime=serving_runtime)

    result = owner.reconcile(expected_generation=7)

    assert result == {
        "reconciled": 0, "claimed": 0, "recovery_pending": False,
        "runtime_generation": 7, "reason": "no pending recovery claim",
    }
