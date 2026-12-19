from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
UNIT = ROOT / "ops" / "systemd" / "locus-gateway-qualification@.service"


def test_qualification_service_is_temporary_loopback_only_and_state_isolated():
    unit = UNIT.read_text()
    assert "User=locus-gateway" in unit
    assert "Group=locus-gateway" in unit
    assert "HOME=/nonexistent" in unit
    assert "ProtectHome=true" in unit
    assert "ProtectSystem=strict" in unit
    assert "IPAddressDeny=any" in unit
    assert "IPAddressAllow=localhost" in unit
    assert "RestrictAddressFamilies=AF_UNIX AF_INET" in unit
    assert "--bind 127.0.0.1 --port 18770" in unit
    assert "LOCUS_STATE_DIR=/var/lib/locus-gateway-qualification/%i" in unit
    assert "LOCUS_RUNTIME_DIR=/run/locus-gateway-qualification/%i" in unit
    assert "LOCUS_CAPACITY_SOCKET=/run/locus-concurrency/concurrency.sock" in unit
    assert "LOCUS_OPERATOR_BROKER_SOCKET=/run/locus-operator-broker/broker.sock" in unit
    assert "EnvironmentFile=/etc/locus-gateway-qualification/%i/runtime.env" in unit
    assert "LoadCredential=freeinference-production-api-key:/etc/locus-gateway-qualification/%i/credentials/provider-key" in unit
    assert "Restart=no" in unit
    assert "[Install]" not in unit
    assert "/etc/locus/credentials/" not in unit


def test_qualification_service_uses_an_installed_immutable_application_release():
    unit = UNIT.read_text()
    assert "ConditionPathIsDirectory=/usr/local/share/locus/applications/%i" in unit
    assert "WorkingDirectory=/usr/local/share/locus/applications/%i" in unit
    assert "ExecStart=/usr/local/share/locus/applications/%i/venv/bin/python" in unit
    assert "/usr/local/share/locus/current" not in unit
