import os
import json

import pytest

from gateway.deployment.activation import (
    candidate_dropin,
    checkpoint_override,
    restore_override,
    write_candidate_dropin,
)


def test_candidate_dropin_is_paused_and_preserves_only_credential_sources():
    rendered = candidate_dropin(
        "/releases/candidate",
        credential_directives=(
            "LoadCredential=jev-key:/run/credentials/jev",
            "ImportCredential=provider-*",
        ),
    )
    assert "ExecStart=\n" in rendered
    assert "ExecStart=/releases/candidate/venv/bin/python " in rendered
    assert "Environment=LOCUS_START_PAUSED=1\n" in rendered
    assert "LoadCredential=jev-key:/run/credentials/jev\n" in rendered
    assert "ImportCredential=provider-*\n" in rendered


@pytest.mark.parametrize("release_root", (
    "relative/release", "/releases/with space", "/releases/../candidate",
    "/releases/candidate\nEnvironment=LOCUS_API_KEY=secret",
    "/releases/percent%name", "/releases/dollar$name",
    '/releases/double"quote', "/releases/single'quote", "/", "//", "///",
))
def test_candidate_dropin_rejects_unsafe_release_paths(release_root):
    with pytest.raises(ValueError):
        candidate_dropin(release_root)


@pytest.mark.parametrize("directive", (
    "Environment=LOCUS_API_KEY=secret",
    "LoadCredential=key:/path\nExecStart=/attacker",
    "LoadCredential=",
))
def test_candidate_dropin_rejects_unapproved_credential_directives(directive):
    with pytest.raises(ValueError):
        candidate_dropin(
            "/releases/candidate", credential_directives=(directive,))


def test_atomic_publisher_refuses_symlink_target(tmp_path):
    target = tmp_path / "override.conf"
    referent = tmp_path / "referent.conf"
    referent.write_text("Environment=KEEP=1\n", encoding="utf-8")
    target.symlink_to(referent)

    with pytest.raises(ValueError, match="regular non-symlink"):
        write_candidate_dropin(target, "/releases/candidate")

    assert target.is_symlink()
    assert referent.read_text(encoding="utf-8") == "Environment=KEEP=1\n"


def test_publisher_output_mode_and_content_are_stable(tmp_path):
    target = tmp_path / "override.conf"
    target.write_text(
        "LoadCredential=jev:/run/jev\n"
        "Environment=LOCUS_API_KEY=discard-me\n"
        "ExecStart=/old\n",
        encoding="utf-8",
    )

    write_candidate_dropin(target, "/releases/candidate")

    assert target.read_text(encoding="utf-8") == candidate_dropin(
        "/releases/candidate",
        credential_directives=("LoadCredential=jev:/run/jev",),
    )
    assert os.stat(target).st_mode & 0o777 == 0o644
    assert sorted(path.name for path in tmp_path.iterdir()) == ["override.conf"]


def test_checkpoint_restores_exact_bytes_and_metadata_without_journaling_contents(tmp_path):
    target = tmp_path / "override.conf"
    target.write_text(
        "[Service]\n"
        "LoadCredential=provider:/run/private/provider\n"
        "Environment=LOCUS_PRIVATE_VALUE=never-copy\n"
        "ExecStart=/old/release\n",
        encoding="utf-8",
    )
    target.chmod(0o640)
    original = target.read_bytes()
    original_stat = os.stat(target)
    manifest = tmp_path / "private-state" / "transaction.json"

    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-123",
        candidate_release_root="/releases/candidate")
    assert checkpoint_override(
        target, manifest, checkpoint_id="txn-123",
        candidate_release_root="/releases/candidate") == receipt
    assert receipt == {
        "verified": True, "evidence_id": "txn-123",
        "recovery_reference": str(manifest),
    }
    assert b"never-copy" not in manifest.read_bytes()
    assert stat_mode(manifest) == 0o600
    content_backup = manifest.with_suffix(".json.content")
    assert content_backup.read_bytes() == original
    assert stat_mode(content_backup) == 0o600

    write_candidate_dropin(target, "/releases/candidate")
    result = restore_override(target, receipt["recovery_reference"])

    restored_stat = os.stat(target)
    assert result["verified"] is True
    assert target.read_bytes() == original
    assert os.stat(target).st_mode & 0o777 == original_stat.st_mode & 0o777
    assert restored_stat.st_uid == original_stat.st_uid
    assert restored_stat.st_gid == original_stat.st_gid


def test_checkpoint_restores_prior_absence_only_over_its_candidate(tmp_path):
    target = tmp_path / "new-override.conf"
    manifest = tmp_path / "private-state" / "new-override.json"
    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-absent",
        candidate_release_root="/releases/candidate")
    write_candidate_dropin(target, "/releases/candidate")
    assert checkpoint_override(
        target, manifest, checkpoint_id="txn-absent",
        candidate_release_root="/releases/candidate") == receipt

    result = restore_override(target, receipt["recovery_reference"])

    assert result == {"verified": True, "exists": False}
    assert not target.exists()


def test_checkpoint_restores_original_after_approved_prior_paused_dropin(tmp_path):
    target = tmp_path / "override.conf"
    original = (
        "[Service]\n"
        "LoadCredential=provider:/run/private/provider\n"
        "Environment=LOCUS_START_PAUSED=0\n"
        "ExecStart=/old/release\n"
    )
    target.write_text(original, encoding="utf-8")
    manifest = tmp_path / "private-state" / "transaction.json"

    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-rollback-pause",
        candidate_release_root="/releases/candidate",
        candidate_release_roots=("/releases/previous",),
    )
    metadata = json.loads(manifest.read_text(encoding="utf-8"))
    assert metadata["schema"] == 2
    assert len(metadata["candidate_sha256s"]) == 2

    write_candidate_dropin(target, "/releases/candidate")
    write_candidate_dropin(target, "/releases/previous")
    restored = restore_override(target, receipt["recovery_reference"])

    assert restored["verified"] is True
    assert target.read_text(encoding="utf-8") == original


def test_checkpoint_refuses_unlisted_intermediate_override(tmp_path):
    target = tmp_path / "override.conf"
    target.write_text("LoadCredential=provider:/run/provider\n", encoding="utf-8")
    manifest = tmp_path / "private-state" / "transaction.json"
    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-unlisted-intermediate",
        candidate_release_root="/releases/candidate",
        candidate_release_roots=("/releases/previous",),
    )
    write_candidate_dropin(target, "/releases/other")

    with pytest.raises(ValueError, match="refusing to overwrite"):
        restore_override(target, receipt["recovery_reference"])


def test_checkpoint_refuses_to_overwrite_unowned_override_changes(tmp_path):
    target = tmp_path / "override.conf"
    target.write_text("ExecStart=/previous\n", encoding="utf-8")
    manifest = tmp_path / "private-state" / "transaction.json"
    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-unowned",
        candidate_release_root="/releases/candidate")
    target.write_text("ExecStart=/unrelated-change\n", encoding="utf-8")

    with pytest.raises(ValueError, match="changed after checkpoint"):
        restore_override(target, receipt["recovery_reference"])

    assert target.read_text(encoding="utf-8") == "ExecStart=/unrelated-change\n"


def test_checkpoint_restore_rejects_tampered_private_backup(tmp_path):
    target = tmp_path / "override.conf"
    target.write_text("ExecStart=/previous\n", encoding="utf-8")
    manifest = tmp_path / "private-state" / "transaction.json"
    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-tamper",
        candidate_release_root="/releases/candidate")
    write_candidate_dropin(target, "/releases/candidate")
    manifest.with_suffix(".json.content").write_text(
        "ExecStart=/tampered\n", encoding="utf-8")

    with pytest.raises(ValueError, match="content failed verification"):
        restore_override(target, receipt["recovery_reference"])

    assert "candidate" in target.read_text(encoding="utf-8")


def test_checkpoint_refuses_symlink_sources_and_wrong_restore_target(tmp_path):
    source = tmp_path / "source.conf"
    referent = tmp_path / "referent.conf"
    referent.write_text("ExecStart=/old\n", encoding="utf-8")
    source.symlink_to(referent)
    with pytest.raises(ValueError, match="regular non-symlink"):
        checkpoint_override(
            source, tmp_path / "private-state" / "checkpoint.json",
            checkpoint_id="txn-symlink",
            candidate_release_root="/releases/candidate")

    target = tmp_path / "target.conf"
    target.write_text("ExecStart=/old\n", encoding="utf-8")
    manifest = tmp_path / "private-state" / "checkpoint.json"
    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-wrong-target",
        candidate_release_root="/releases/candidate")
    other = tmp_path / "other.conf"
    other.write_text("ExecStart=/unrelated\n", encoding="utf-8")
    with pytest.raises(ValueError, match="does not identify this override"):
        restore_override(other, receipt["recovery_reference"])


def test_checkpoint_retries_clean_private_orphans_after_interrupted_write(tmp_path):
    target = tmp_path / "override.conf"
    target.write_text("ExecStart=/previous\n", encoding="utf-8")
    checkpoint_dir = tmp_path / "private-state"
    checkpoint_dir.mkdir(mode=0o700)
    manifest = checkpoint_dir / "transaction.json"
    content = manifest.with_suffix(".json.content")
    content.write_text("orphaned-private-content", encoding="utf-8")
    temp_manifest = checkpoint_dir / ".transaction.json.locus-pending"
    temp_manifest.write_text("partial", encoding="utf-8")
    content.chmod(0o600)
    temp_manifest.chmod(0o600)

    receipt = checkpoint_override(
        target, manifest, checkpoint_id="txn-interrupted",
        candidate_release_root="/releases/candidate")

    assert receipt["verified"] is True
    assert not temp_manifest.exists()
    assert content.read_bytes() == target.read_bytes()
    assert not checkpoint_dir.joinpath(
        ".transaction.json.content.locus-pending").exists()


def stat_mode(path):
    return os.stat(path).st_mode & 0o777
