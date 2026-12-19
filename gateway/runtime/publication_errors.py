"""Shared runtime-publication error contract."""

from __future__ import annotations

from typing import Any


class RuntimePublicationError(RuntimeError):
    """A generation is active, but one or more required effects failed."""

    def __init__(self, generation: int, effects: tuple[str, ...],
                 outcomes: tuple[Any, ...] = ()):
        self.generation = int(generation)
        self.effects = tuple(effects)
        self.outcomes = tuple(outcomes)
        super().__init__(
            "generation %d was installed but runtime publication effects "
            "failed (%s); dispatch is blocked" % (
                self.generation, ", ".join(self.effects)))
