"""Startup can use the existing admission authority to begin paused."""
from __future__ import annotations

from gateway.admission import AdmissionController, is_gateway_draining, set_gateway_draining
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
