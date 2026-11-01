"""Environment variable compatibility for the Locus product rename.

``LOCUS_*`` is canonical. Existing ``FI_GW_*`` deployments remain supported;
when both spellings are set, the canonical Locus value wins deterministically.
Alias resolution is read-only: normalizing a process environment never copies
credentials or settings into new keys that could outlive their source value.
"""

from __future__ import annotations

import os
import warnings
from typing import Dict, MutableMapping, Optional

_CANONICAL_PREFIX = "LOCUS_"
_LEGACY_PREFIXES = ("FI_GW_", "FI_GATEWAY_")
_WARNED = False

# Pre-normalization legacy raw values for canonical names whose legacy
# spelling was also present. Normalization overwrites a conflicting legacy
# value with the canonical one, destroying the evidence; this preserves the
# overwritten raw text so fail-closed resolvers can distinguish "same
# meaning" spellings ("1" vs "true") from genuine conflicts. Recomputed on
# every normalization from the values then present, so a later call with
# agreeing values clears a stale entry.
_SUPERSEDED_LEGACY_RAW: Dict[str, str] = {}


def gateway_env(name: str, default: Optional[str] = None,
                environ: Optional[MutableMapping[str, str]] = None
                ) -> Optional[str]:
    """Read one gateway setting with canonical-first legacy fallback.

    ``name`` may be a suffix (``PORT``) or a full ``LOCUS_*`` name. This
    helper is for direct runtime readers that cannot rely on the main config
    loader having normalized the process environment first.
    """
    target = os.environ if environ is None else environ
    if name.startswith(_CANONICAL_PREFIX):
        canonical = name
    else:
        prefix = next((item for item in _LEGACY_PREFIXES
                       if name.startswith(item)), "")
        canonical = (_CANONICAL_PREFIX + name[len(prefix):]
                     if prefix else _CANONICAL_PREFIX + name)
    if canonical in target:
        return target[canonical]
    suffix = canonical[len(_CANONICAL_PREFIX):]
    for prefix in _LEGACY_PREFIXES:
        legacy = prefix + suffix
        if legacy in target:
            return target[legacy]
    return default


def superseded_legacy_raw_value(canonical_name: str) -> Optional[str]:
    """Return the overwritten legacy raw value for a canonical name, if any."""
    return _SUPERSEDED_LEGACY_RAW.get(canonical_name)


def normalize_gateway_environment(
    environ: Optional[MutableMapping[str, str]] = None,
) -> None:
    """Record alias conflicts and emit one warning without mutating ``environ``."""
    global _WARNED
    target = os.environ if environ is None else environ
    _SUPERSEDED_LEGACY_RAW.clear()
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
                _SUPERSEDED_LEGACY_RAW[canonical_name] = target[legacy_name]
            else:
                _SUPERSEDED_LEGACY_RAW.pop(canonical_name, None)
        else:
            legacy_only.append(legacy_name)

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
