"""Atomic publication and snapshots for configuration generations."""
from __future__ import annotations

import threading
from dataclasses import replace
from typing import Callable


class GenerationConflict(ValueError):
    """An administrative update named a stale expected generation.

    Raised when ``expected_generation`` does not match the active
    generation: another reload won the race and the loser must rebase, so
    two concurrent reloads can never interleave into a mixed generation.
    Carries no secret material.
    """

    status = 409
    code = "generation_conflict"

    def __init__(self, expected: int, actual: int) -> None:
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"generation conflict: expected {expected}, "
            f"active generation is {actual}"
        )


class ConfigSnapshot:
    """An immutable installed configuration plus its generation.

    Readers take ``snapshot.config`` ONCE and use that object for the whole
    request, which pins the request to the generation it was accepted under
    even across a hot reload.
    """

    __slots__ = ("generation", "config", "source")

    def __init__(self, generation: int, config: GatewayConfig,
                 source: str = "") -> None:
        self.generation = generation
        self.config = config
        self.source = source

    def __repr__(self) -> str:  # never expose credentials
        return (
            f"ConfigSnapshot(generation={self.generation!r}, "
            f"source={self.source!r}, provider_id={self.config.provider_id!r})"
        )


class ConfigManager:
    """Thread-safe holder of the active configuration generation.

    ``install(candidate)`` validates the COMPLETE candidate snapshot first;
    only if validation passes is the new snapshot published by a single
    atomic attribute assignment under a lock, so no reader can ever observe
    a half-installed configuration. On a validation failure the previous
    valid generation stays active and unchanged and
    :class:`ConfigValidationError` is raised.
    """

    def __init__(self, config: GatewayConfig, source: str = "initial") -> None:
        from gateway.config import ConfigValidationError, _collect_validation_reasons
        reasons = _collect_validation_reasons(config)
        if reasons:
            raise ConfigValidationError(reasons)
        self._lock = threading.Lock()
        self._snapshot = ConfigSnapshot(generation=1, config=config, source=source)
        self._next_generation = 1

    @property
    def snapshot(self) -> ConfigSnapshot:
        """The currently active snapshot (atomic reference read)."""
        return self._snapshot

    @property
    def generation(self) -> int:
        return self._snapshot.generation

    @property
    def config(self) -> GatewayConfig:
        return self._snapshot.config

    def install(self, candidate: GatewayConfig, source: str = "",
                expected_generation: int | None = None,
                before_publish: Callable[[], None] | None = None) -> int:
        """Validate ``candidate`` completely, then install it atomically.

        Returns the new generation. Raises ``ConfigValidationError`` and
        leaves the previous generation active when validation fails. A
        candidate identical in content to the active config still receives a
        NEW generation: installing is a reload event.

        ``expected_generation`` is the caller's precondition: when given
        and not equal to the active generation, ``GenerationConflict`` is
        raised and nothing is installed, so conflicting concurrent
        administrative updates cannot interleave.
        """
        from gateway.config import (
            ConfigValidationError, _collect_validation_reasons, freeze_config,
        )
        with self._lock:
            if (expected_generation is not None
                    and expected_generation != self._snapshot.generation):
                raise GenerationConflict(
                    expected_generation, self._snapshot.generation)
            reasons = _collect_validation_reasons(candidate)
            if reasons:
                raise ConfigValidationError(reasons)
            next_generation = self._next_generation + 1
            # The installed object carries the generation it was installed
            # under, but the caller's candidate is never mutated: stamp a
            # sealed frozen copy instead, so a rejected caller's object
            # stays reusable and no alias can rewrite installed policy.
            installed = freeze_config(
                replace(candidate, generation=next_generation))
            new_snapshot = ConfigSnapshot(
                generation=next_generation, config=installed, source=source
            )
            # A durable source owner may commit its already validated
            # document here. Generation CAS and the source write share this
            # manager lock, so neither can publish against stale state.
            if before_publish is not None:
                before_publish()
            self._next_generation = next_generation
            # Single attribute swap: the only publication point.
            self._snapshot = new_snapshot
            return self._snapshot.generation

    def reload_from_env(self) -> int:
        """Reload configuration from canonical LOCUS_* variables."""
        from gateway.config import GatewayConfig
        return self.install(GatewayConfig.from_env(), source="env")

    def reload_from_file(self, path: str) -> int:
        """Reload the configuration from a structured TOML file path."""
        from gateway.config import build_config_from_file
        return self.install(build_config_from_file(path), source=f"file:{path}")
