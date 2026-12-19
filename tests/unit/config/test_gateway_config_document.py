"""Canonical TOML model declaration updates remain bounded and atomic."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from gateway.config import build_config_from_file
from gateway.config import ConfigManager, GenerationConflict
from gateway.config_document import (
    ConfigDocumentConflict,
    ConfigDocumentError,
    config_document_digest,
    prepare_model_document_update,
)
from gateway.runtime.composition import build_runtime


BASE_DOCUMENT = '''# Keep deployment-owned settings and references intact.
[gateway]
max_concurrent_global = 7

[[providers]]
name = "opencode_go"
url = "https://opencode.ai"

[[accounts]]
name = "staging"
upstream = "https://opencode.ai"

[[models]]
id = "existing-model"
provider = "opencode_go"
account = "staging"

[secrets]
provider_key = "env:LOCUS_TEST_OPENCODE_KEY"
'''


def _source(tmp_path: Path) -> Path:
    path = tmp_path / "locus.toml"
    path.write_text(BASE_DOCUMENT, encoding="utf-8")
    path.chmod(0o640)
    return path


def _selected_model(model_id="new-model"):
    return {
        "id": model_id,
        "provider": "opencode_go",
        "account": "staging",
        "upstream_model_id": model_id,
    }


def test_prepare_appends_only_explicit_models_and_preserves_source(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()

    with prepare_model_document_update(
            path, [_selected_model()],
            expected_digest=hashlib.sha256(before).hexdigest()) as update:
        assert path.read_bytes() == before
        assert stat_mode(update.candidate_path) == 0o600
        candidate = build_config_from_file(str(update.candidate_path))
        assert update.added_model_ids == ("new-model",)
        assert update.source_digest == hashlib.sha256(before).hexdigest()
        assert candidate.declared_models[-1] == _selected_model()
        candidate_text = update.candidate_path.read_text(encoding="utf-8")
        assert candidate_text.startswith(BASE_DOCUMENT)
        assert 'provider_key = "env:LOCUS_TEST_OPENCODE_KEY"' in candidate_text
        assert candidate_text.count("[[models]]") == 2


def test_commit_is_atomic_mode_preserving_and_idempotent(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()
    digest = hashlib.sha256(before).hexdigest()

    with prepare_model_document_update(
            path, [_selected_model()], expected_digest=digest) as update:
        update.commit()
        assert update.committed
        assert path.read_bytes().startswith(before)
        assert stat_mode(path) == 0o640
        assert os.stat(path).st_uid == os.stat(tmp_path).st_uid
        assert os.stat(path).st_gid == os.stat(tmp_path).st_gid
        assert config_document_digest(path) == update.candidate_digest

    committed = path.read_bytes()
    with prepare_model_document_update(
            path, [_selected_model()],
            expected_digest=hashlib.sha256(committed).hexdigest()) as update:
        assert update.added_model_ids == ()
        update.commit()
    assert path.read_bytes() == committed


def test_prepare_rejects_stale_digest_and_invalid_provider_without_mutation(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()

    with pytest.raises(ConfigDocumentConflict):
        prepare_model_document_update(
            path, [_selected_model()], expected_digest="0" * 64)

    with pytest.raises(ConfigDocumentError, match="valid configuration"):
        prepare_model_document_update(
            path,
            [{**_selected_model(), "provider": "unconfigured"}],
            expected_digest=hashlib.sha256(before).hexdigest())
    assert path.read_bytes() == before


def test_commit_rejects_source_changed_after_prepare(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()
    update = prepare_model_document_update(
        path, [_selected_model()],
        expected_digest=hashlib.sha256(before).hexdigest())
    external = before + b"\n# operator edit\n"
    path.write_bytes(external)
    try:
        with pytest.raises(ConfigDocumentConflict):
            update.commit()
        assert path.read_bytes() == external
    finally:
        update.close()
    assert not update.candidate_path.exists()


def test_commit_rejects_candidate_modified_after_validation(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()
    update = prepare_model_document_update(
        path, [_selected_model()],
        expected_digest=hashlib.sha256(before).hexdigest())
    try:
        update.candidate_path.write_bytes(b"[gateway]\nmax_concurrent_global = 999\n")
        with pytest.raises(ConfigDocumentConflict, match="candidate changed"):
            update.commit()
        assert path.read_bytes() == before
        assert not update.committed
    finally:
        update.close()


def test_commit_rejects_candidate_replaced_by_symlink(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()
    target = tmp_path / "attacker-controlled.toml"
    target.write_bytes(b"[gateway]\nmax_concurrent_global = 999\n")
    update = prepare_model_document_update(
        path, [_selected_model()],
        expected_digest=hashlib.sha256(before).hexdigest())
    try:
        update.candidate_path.unlink()
        update.candidate_path.symlink_to(target)
        with pytest.raises(ConfigDocumentConflict):
            update.commit()
        assert path.read_bytes() == before
        assert target.read_bytes() == b"[gateway]\nmax_concurrent_global = 999\n"
        assert not update.committed
    finally:
        update.close()


def test_commit_replace_failure_leaves_source_unchanged(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()
    update = prepare_model_document_update(
        path, [_selected_model()],
        expected_digest=hashlib.sha256(before).hexdigest())
    try:
        with patch("gateway.config_document.os.replace",
                   side_effect=OSError("simulated replacement failure")):
            with pytest.raises(ConfigDocumentError, match="could not be committed"):
                update.commit()
        assert path.read_bytes() == before
    finally:
        update.close()
    assert not update.candidate_path.exists()


def test_commit_fails_closed_when_owner_metadata_cannot_be_preserved(tmp_path):
    path = _source(tmp_path)
    before = path.read_bytes()
    update = prepare_model_document_update(
        path, [_selected_model()],
        expected_digest=hashlib.sha256(before).hexdigest())
    update.source_gid = os.stat(path).st_gid + 1
    try:
        with patch("gateway.config_document.os.fchown",
                   side_effect=PermissionError("not permitted")):
            with pytest.raises(ConfigDocumentError, match="owner metadata"):
                update.commit()
        assert path.read_bytes() == before
        assert os.stat(path).st_gid == os.stat(tmp_path).st_gid
    finally:
        update.close()


def test_runtime_cas_commits_document_and_generation_together(tmp_path):
    path = _source(tmp_path)
    with patch.dict(os.environ, {}, clear=True):
        config = build_config_from_file(str(path))
        manager = ConfigManager(config, source="file")
        runtime = build_runtime(config, source="file")
        runtime.manager = manager
        before = path.read_bytes()
        update = prepare_model_document_update(
            path, [_selected_model()],
            expected_digest=hashlib.sha256(before).hexdigest())
        try:
            candidate = build_config_from_file(str(update.candidate_path))
            prepared = runtime.prepare_generation(
                candidate, source="model-catalog-sync")

            def commit_source():
                assert manager.generation == 1
                assert runtime.generation.generation == 1
                update.commit()

            installed = runtime.install_generation(
                prepared, expected=1, source_commit=commit_source)
            assert installed.generation == 2
            assert manager.generation == runtime.generation.generation == 2
            assert manager.config.declared_models[-1] == _selected_model()
            assert config_document_digest(path) == update.candidate_digest
        finally:
            update.close()


def test_stale_runtime_generation_does_not_commit_document(tmp_path):
    path = _source(tmp_path)
    with patch.dict(os.environ, {}, clear=True):
        config = build_config_from_file(str(path))
        manager = ConfigManager(config, source="file")
        runtime = build_runtime(config, source="file")
        runtime.manager = manager
        before = path.read_bytes()
        update = prepare_model_document_update(
            path, [_selected_model()],
            expected_digest=hashlib.sha256(before).hexdigest())
        try:
            candidate = build_config_from_file(str(update.candidate_path))
            prepared = runtime.prepare_generation(
                candidate, source="model-catalog-sync")
            with pytest.raises(GenerationConflict):
                runtime.install_generation(
                    prepared, expected=0, source_commit=update.commit)
            assert path.read_bytes() == before
            assert manager.generation == runtime.generation.generation == 1
        finally:
            update.close()


def test_source_commit_failure_keeps_runtime_generation_unchanged(tmp_path):
    path = _source(tmp_path)
    with patch.dict(os.environ, {}, clear=True):
        config = build_config_from_file(str(path))
        manager = ConfigManager(config, source="file")
        runtime = build_runtime(config, source="file")
        runtime.manager = manager
        before = path.read_bytes()
        update = prepare_model_document_update(
            path, [_selected_model()],
            expected_digest=hashlib.sha256(before).hexdigest())
        try:
            candidate = build_config_from_file(str(update.candidate_path))
            prepared = runtime.prepare_generation(
                candidate, source="model-catalog-sync")
            with patch("gateway.config_document.os.replace",
                       side_effect=OSError("simulated replacement failure")):
                with pytest.raises(ConfigDocumentError):
                    runtime.install_generation(
                        prepared, expected=1, source_commit=update.commit)
            assert path.read_bytes() == before
            assert manager.generation == runtime.generation.generation == 1
        finally:
            update.close()


def test_file_config_preserves_explicit_account_capacity_scopes(tmp_path):
    path = tmp_path / "locus.toml"
    path.write_text(
        BASE_DOCUMENT + '''
[[account_capacity_limits]]
provider = "opencode_go"
account = "shared-account"
max_concurrent_requests = 2
''',
        encoding="utf-8",
    )
    with patch.dict(os.environ, {"LOCUS_TEST_OPENCODE_KEY": "test-value"}):
        config = build_config_from_file(str(path))

    assert config.account_capacity_limits == ({
        "provider": "opencode_go",
        "account": "shared-account",
        "max_concurrent_requests": 2,
    },)


def stat_mode(path: Path) -> int:
    return os.stat(path).st_mode & 0o777
