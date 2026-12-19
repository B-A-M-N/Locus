"""Startup can use the existing admission authority to begin paused."""
from __future__ import annotations

import gateway.admission as admission_facade
from gateway.admission import (
    AdmissionController, annotate_gateway_drain, gateway_drain_provenance,
    is_gateway_draining, set_gateway_draining,
)
from gateway.config import GatewayConfig
from gateway.runtime import startup


def test_start_paused_seeds_existing_admission_authority(monkeypatch):
    set_gateway_draining(False)
    monkeypatch.setenv("LOCUS_START_PAUSED", "1")
    config = GatewayConfig()
    try:
        assert startup.configure_startup_admission() is True
        assert is_gateway_draining() is True
        controller = AdmissionController(config)
        assert controller.is_draining() is True
        assert controller.get_status()["draining"] is True
    finally:
        set_gateway_draining(False)


def test_default_startup_does_not_clear_an_existing_admission_drain(monkeypatch):
    set_gateway_draining(True)
    monkeypatch.delenv("LOCUS_START_PAUSED", raising=False)
    try:
        assert startup.configure_startup_admission() is False
        assert is_gateway_draining() is True
    finally:
        set_gateway_draining(False)


def test_start_paused_records_startup_drain_provenance(monkeypatch):
    set_gateway_draining(False)
    monkeypatch.setenv("LOCUS_START_PAUSED", "1")
    try:
        assert startup.configure_startup_admission() is True
        provenance = gateway_drain_provenance()
        assert provenance["origin"] == "startup"
        assert provenance["reason_code"] == "start_paused"
        assert isinstance(provenance["since"], float)
        assert provenance["operator_action_id"] == ""
        assert provenance["deployment_release_id"] == ""
    finally:
        set_gateway_draining(False)


def test_startup_annotates_release_identity_into_drain_provenance(monkeypatch):
    set_gateway_draining(False)
    monkeypatch.setenv("LOCUS_START_PAUSED", "1")
    try:
        assert startup.configure_startup_admission() is True
        first = gateway_drain_provenance()["since"]
        # Receipt construction after build_runtime annotates the release id.
        assert annotate_gateway_drain(deployment_release_id="release-abc") is True
        provenance = gateway_drain_provenance()
        assert provenance["deployment_release_id"] == "release-abc"
        # The annotation does not reset when the current pause began.
        assert provenance["since"] == first
        assert provenance["origin"] == "startup"
    finally:
        set_gateway_draining(False)


def test_annotation_without_an_active_drain_never_sets_one():
    set_gateway_draining(False)
    try:
        assert annotate_gateway_drain(
            origin="startup", deployment_release_id="release-abc") is False
        assert is_gateway_draining() is False
        assert gateway_drain_provenance() is None
    finally:
        set_gateway_draining(False)


def test_operator_drain_carries_provenance_and_resume_clears_it():
    set_gateway_draining(False)
    try:
        set_gateway_draining(
            True, origin="operator", reason_code="operator_pause",
            operator_action_id="op-123",
            deployment_release_id="release-abc")
        provenance = gateway_drain_provenance()
        assert provenance == {
            "origin": "operator",
            "reason_code": "operator_pause",
            "since": provenance["since"],
            "operator_action_id": "op-123",
            "deployment_release_id": "release-abc",
        }
        set_gateway_draining(False)
        assert is_gateway_draining() is False
        assert gateway_drain_provenance() is None
    finally:
        set_gateway_draining(False)


def test_provenance_values_are_bounded_and_content_free():
    set_gateway_draining(False)
    try:
        set_gateway_draining(
            True, origin="x" * 500, reason_code="y\x01" * 200,
            operator_action_id="z" * 500)
        provenance = gateway_drain_provenance()
        assert len(provenance["origin"]) <= 128
        assert "\x01" not in provenance["reason_code"]
        assert len(provenance["operator_action_id"]) <= 128
    finally:
        set_gateway_draining(False)


def test_facade_exports_the_provenance_owners():
    for name in ("annotate_gateway_drain", "gateway_drain_provenance",
                 "DRAIN_REASON_START_PAUSED", "DRAIN_REASON_OPERATOR_PAUSE"):
        assert hasattr(admission_facade, name)
