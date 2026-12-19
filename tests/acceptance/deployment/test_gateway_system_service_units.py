from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
UNITS = ROOT / "ops" / "systemd"


def _directives(text: str, name: str) -> list[str]:
    return [line.split("=", 1)[1] for line in text.splitlines()
            if line.startswith(name + "=")]


def test_gateway_system_service_uses_private_go_identity_and_state():
    unit = (UNITS / "locus-gateway@.service").read_text()
    for expected in (
        "User=locus-gateway",
        "Group=locus-logs",
        "SupplementaryGroups=locus-gateway",
        "StateDirectory=locus-gateway",
        "StateDirectoryMode=0700",
        "LogsDirectory=locus",
        "LogsDirectoryMode=0750",
        "UMask=0027",
        "Environment=HOME=/nonexistent",
        "Environment=LOCUS_STATE_DIR=/var/lib/locus-gateway",
        "Environment=LOCUS_RUNTIME_DIR=/run/locus-gateway",
        "Environment=LOCUS_LOG_FILE=/var/log/locus/gateway-requests.jsonl",
        "Environment=LOCUS_CAPACITY_MODE=go",
        "Environment=LOCUS_OPERATOR_IDENTITY_MODE=split_identity",
        "Environment=LOCUS_CAPACITY_SOCKET=/run/locus-concurrency/concurrency.sock",
        "Environment=LOCUS_CAPACITY_OPERATOR_SOCKET=/run/locus-concurrency/operator.sock",
        "Environment=LOCUS_OPERATOR_BROKER_SOCKET=/run/locus-operator-broker/broker.sock",
        "ConditionPathIsDirectory=/usr/local/share/locus/applications/%i",
        "WorkingDirectory=/usr/local/share/locus/applications/%i",
        "ExecStart=/usr/local/share/locus/applications/%i/venv/bin/python",
        "ProtectHome=true",
        "ProtectSystem=strict",
    ):
        assert expected in unit
    assert "ExecStart=/usr/local/share/locus/current" not in unit
    assert "Requires=locus-concurrencyd.service locus-operator-broker.service" in unit
    assert "EnvironmentFile=" not in unit
    # LOC-D14: provider credentials are generated into a configuration-aware
    # drop-in rather than hardcoded into the base template.
    assert _directives(unit, "LoadCredential") == []
    assert not any("API_KEY=" in line for line in unit.splitlines()
                   if line.startswith("Environment="))


def test_provider_credential_dropin_is_configuration_aware_loc_d14(tmp_path):
    import pytest
    from gateway.deployment.service_profile import (
        render_provider_credentials_dropin,
        validate_provider_credentials,
    )

    cred_dir = tmp_path / "credentials"
    cred_dir.mkdir(mode=0o700)
    # Only configure a subset of providers (OpenCode Go/Zen omitted).
    configured = ["freeinference", "openrouter", "meta"]
    for name in (
        "freeinference-production-api-key",
        "openrouter-api-key",
        "meta-api-key",
    ):
        p = cred_dir / name
        p.write_text("synthetic\n")
        p.chmod(0o400)

    dropin = render_provider_credentials_dropin(configured, credential_dir=cred_dir)
    assert f"LoadCredential=freeinference-production-api-key:{cred_dir}/freeinference-production-api-key" in dropin
    assert f"LoadCredential=openrouter-api-key:{cred_dir}/openrouter-api-key" in dropin
    assert f"LoadCredential=meta-api-key:{cred_dir}/meta-api-key" in dropin
    # Unconfigured providers must NOT appear.
    assert "opencode-go" not in dropin
    assert "nvidia-nim" not in dropin

    broker_unit = (UNITS / "locus-operator-broker.service").read_text()
    result = validate_provider_credentials(
        configured, credential_dir=cred_dir, check_files=True,
        broker_unit_text=broker_unit,
    )
    assert result["ready"] is True
    assert result["broker_isolated"] is True

    # Missing required credential must fail readiness.
    with pytest.raises(ValueError, match="required provider credentials missing"):
        validate_provider_credentials(
            ["freeinference", "nvidia-nim"],
            credential_dir=cred_dir,
            check_files=True,
        )

    # Broker inheriting a provider credential must be rejected.
    bad_broker = broker_unit + "\nLoadCredential=openrouter-api-key:/etc/locus/credentials/openrouter-api-key\n"
    with pytest.raises(ValueError, match="operator broker must never inherit"):
        validate_provider_credentials(
            configured, credential_dir=cred_dir, check_files=True,
            broker_unit_text=bad_broker,
        )


def test_exclusive_instance_activation_and_shared_log_permissions_loc_d13(tmp_path):
    import pytest
    from gateway.deployment.service_profile import (
        check_exclusive_instance_activation,
        verify_shared_log_permissions,
    )

    # Same instance or unrelated units are allowed.
    check_exclusive_instance_activation(
        "locus-gateway@locus-new.service",
        ["locus-concurrencyd.service", "locus-operator-broker.service"],
    )
    # Concurrent gateway instance or legacy fi-gateway.service must be refused.
    with pytest.raises(ValueError, match="conflicting instance"):
        check_exclusive_instance_activation(
            "locus-gateway@locus-new.service",
            ["locus-gateway@locus-old.service"],
        )
    with pytest.raises(ValueError, match="conflicting instance"):
        check_exclusive_instance_activation(
            "locus-gateway@locus-new.service",
            ["fi-gateway.service"],
        )
    with pytest.raises(ValueError, match="conflicting instance"):
        check_exclusive_instance_activation(
            "locus-dashboard@locus-new.service",
            ["locus-dashboard.service"],
        )

    # Shared log readability vs private state isolation.
    log_dir = tmp_path / "log"
    log_dir.mkdir(mode=0o750)
    log_dir.chmod(0o750)
    log_file = log_dir / "gateway-requests.jsonl"
    log_file.write_text('{"event":"ok"}\n')
    log_file.chmod(0o640)
    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    state_dir.chmod(0o700)

    checked = verify_shared_log_permissions(log_dir, log_file, state_dir)
    assert checked["isolated"] is True

    # Group-readable private state dir must be refused.
    state_dir.chmod(0o750)
    with pytest.raises(ValueError, match="private state directory mode"):
        verify_shared_log_permissions(log_dir, log_file, state_dir)


def test_dashboard_shares_aligned_release_and_only_local_status_state():
    unit = (UNITS / "locus-dashboard@.service").read_text()
    assert "After=locus-gateway@%i.service" in unit
    assert "Requires=locus-gateway@%i.service" in unit
    assert "User=locus-dashboard" in unit
    assert "Group=locus-logs" in unit
    assert "Environment=HOME=/nonexistent" in unit
    assert "StateDirectory=locus-dashboard" in unit
    assert "StateDirectoryMode=0700" in unit
    assert "Environment=LOCUS_STATE_DIR=/var/lib/locus-dashboard" in unit
    assert "Environment=LOCUS_RUNTIME_DIR=/run/locus-dashboard" in unit
    assert "WorkingDirectory=/usr/local/share/locus/applications/%i" in unit
    assert "ExecStart=/usr/local/share/locus/applications/%i/venv/bin/locus-dashboard" in unit
    assert "ExecStart=/usr/local/share/locus/current" not in unit
    assert "ProtectHome=true" in unit
    assert "ProtectSystem=strict" in unit
    assert _directives(unit, "LoadCredential") == [
        "status-api-key:/var/lib/locus-gateway/status_secret"]
    assert "LOCUS_DASHBOARD_GATEWAY=http://127.0.0.1:18769" in unit
    assert "Environment=LOCUS_DASHBOARD_LOG_FILE=/var/log/locus/gateway-requests.jsonl" in unit
    assert "ReadOnlyPaths=/var/log/locus" in unit
    assert "ReadWritePaths=/var/lib/locus-gateway" not in unit
    assert "freeinference" not in unit.lower()


def test_dashboard_reads_systemd_status_credential_without_state_sharing(
        tmp_path, monkeypatch):
    from gateway.dashboard import _local_status_key

    credential_dir = tmp_path / "credentials"
    credential_dir.mkdir(mode=0o700)
    credential = credential_dir / "status-api-key"
    credential.write_text("synthetic-status-value\n")
    credential.chmod(0o400)
    dashboard_state = tmp_path / "dashboard-state"
    dashboard_state.mkdir(mode=0o700)
    (dashboard_state / "status_secret").write_text("must-not-be-used")
    (dashboard_state / "status_secret").chmod(0o600)
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(credential_dir))
    monkeypatch.setenv("LOCUS_STATE_DIR", str(dashboard_state))
    monkeypatch.delenv("LOCUS_STATUS_API_KEY", raising=False)

    assert _local_status_key() == "synthetic-status-value"

    credential.unlink()
    credential.symlink_to(dashboard_state / "status_secret")
    assert _local_status_key() == ""
