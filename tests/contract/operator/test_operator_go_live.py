"""Operator pause/resume against a LIVE sidecar (go authority).

Closes the qualification gap left by ``test_operator_authority.py``,
which proves command routing with scripted fakes: this file drives
the real ``_GoOperatorAuthority`` handle (real operator client)
over IPC) against a real ``concurrencyd`` and proves the actual Go
admission state changes and the readback agrees:

* ``set_drain(True)`` flips the sidecar; ``snapshot_live`` read back
  from ``GetHealth`` reports ``draining is True`` with the live
  epoch/policy revision.
* A fresh ``acquire`` while draining is refused (no admitted grant).
* ``set_drain(False)`` re-opens; a fresh ``acquire`` is admitted and
  releasable; pools drain to zero.

Synthetic capacity plane only: no provider traffic, private socket.
``verify_mutation`` is intentionally not exercised here — it couples
to the gateway control socket, which does not exist in this
fixture; the sidecar ``GetHealth`` readback is the authority of
record for admission state.
"""
from __future__ import annotations

import pytest

from gateway.runtime.go_capacity_client import GoCapacityAuthority
from gateway.runtime.go_operator_client import GoOperatorAuthority
from gateway.runtime.operator_cli import _GoOperatorAuthority
from tests.integration.authority.test_go_authority_live import (
    _binary,
    _LiveSidecar,
    _request,
)


def _operator(tmp_factory, tmp_path) -> tuple:
    binary = _binary(tmp_factory)
    sock = str(tmp_path / "opgo.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "2"])
    # the drain is an OPERATOR-role operation: the CLI drives the
    # operator client
    client = GoOperatorAuthority(socket_path=sidecar.sock)
    # admission is the WORKER role's operation: it runs on a worker
    # client, exactly as in production (the operator role holds no
    # admission handles and exposes no admission operation).
    worker = GoCapacityAuthority(socket_path=sidecar.sock)
    return sidecar, _GoOperatorAuthority(client), worker


def test_pause_refuses_new_grants_resume_readmits(tmp_path_factory,
                                                  tmp_path):
    """Pause flips live drain, refuses grants, resume restores."""
    sidecar, authority, client = _operator(tmp_path_factory, tmp_path)
    try:
        # Control: admission works before the pause.
        first = client.acquire(_request("op-live-1"))
        assert first.verdict == "admitted", first
        client.release(first.ticket, outcome="succeeded")

        paused = authority.set_drain(True)
        assert isinstance(paused, dict), paused
        live = authority.snapshot_live()
        assert live.get("serving_authority") == "go", live
        assert live.get("draining") is True, live
        assert isinstance(live.get("epoch"), int), live

        refused = client.acquire(_request("op-live-2"))
        assert refused.verdict != "admitted", refused

        resumed = authority.set_drain(False)
        assert isinstance(resumed, dict), resumed
        live = authority.snapshot_live()
        assert live.get("draining") is False, live

        second = client.acquire(_request("op-live-3"))
        assert second.verdict == "admitted", second
        client.release(second.ticket, outcome="succeeded")

        health = client.snapshot().detail
        assert int(health.get("active", 0) or 0) == 0, health
        assert int(health.get("queued", 0) or 0) == 0, health
    finally:
        sidecar.stop()
