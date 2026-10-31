"""Environment variable compatibility for the Locus product rename.

``LOCUS_*`` is canonical. Existing ``FI_GW_*`` deployments remain supported;
when both spellings are set, the canonical Locus value wins deterministically.
The legacy spelling is retained in ``os.environ`` as a compatibility alias so
older internal readers and provider integrations continue to work during the
migration.
"""

from __future__ import annotations

import os
import warnings
from typing import MutableMapping, Optional

_CANONICAL_PREFIX = "LOCUS_"
_LEGACY_PREFIXES = ("FI_GW_", "FI_GATEWAY_")
_WARNED = False


def normalize_gateway_environment(
    environ: Optional[MutableMapping[str, str]] = None,
) -> None:
    """Apply Locus-over-legacy precedence and emit one deprecation warning."""
    global _WARNED
    target = os.environ if environ is None else environ
    legacy_names = [
        name for name in tuple(target)
        if any(name.startswith(prefix) for prefix in _LEGACY_PREFIXES)
    ]
    conflicts = []
    legacy_only = []
    for legacy_name in legacy_names:
        prefix = next(p for p in _LEGACY_PREFIXES if legacy_name.startswith(p))
        canonical_name = _CANONICAL_PREFIX + legacy_name[len(prefix):]
        if canonical_name in target:
            if target[canonical_name] != target[legacy_name]:
                conflicts.append(canonical_name)
            target[legacy_name] = target[canonical_name]
        else:
            legacy_only.append(legacy_name)

    # Copy canonical-only settings to the legacy key expected by existing
    # readers. This is process-local compatibility state; no file is changed.
    for canonical_name in tuple(target):
        if canonical_name.startswith(_CANONICAL_PREFIX):
            for prefix in _LEGACY_PREFIXES:
                target[prefix + canonical_name[len(_CANONICAL_PREFIX):]] = target[canonical_name]

    if _WARNED or not legacy_names:
        return
    _WARNED = True
    if conflicts:
        warnings.warn(
            "LOCUS_* takes precedence over conflicting legacy gateway settings; "
            "FI_GW_* and FI_GATEWAY_* are deprecated",
            DeprecationWarning,
            stacklevel=2,
        )
    elif legacy_only:
        warnings.warn(
            "FI_GW_* and FI_GATEWAY_* environment variables are deprecated; use LOCUS_*",
            DeprecationWarning,
            stacklevel=2,
        )
