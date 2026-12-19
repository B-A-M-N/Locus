"""Provider-agnostic tool name translation for protocol incompatibilities.

WHY THIS EXISTS: OpenAI-Responses namespace tool containers are flattened to
dotted flat function tools (``muse`` + ``write_file`` -> ``muse.write_file``),
but the provider function-name grammar ^[A-Za-z][A-Za-z0-9_-]{0,63}$ excludes
dots and requires a leading letter. A provider enforcing strict validation
rejects dotted or badly-led names with HTTP 400.

This module provides bidirectional translation: canonical dotted names are
rewritten to provider-legal aliases on the request path, and the aliases are
translated back to the canonical names on the response path so the client-visible
contract is unchanged.

The canonical dotted form is the COMMITTED client-visible name (see
flatten_namespace_tools in gateway/providers/freeinference.py): it preserves
the structure and disambiguation that namespace flattening established.

DESIGN:
- Alias generation is deterministic and collision-free.
- Names that are already provider-legal pass through unchanged.
- The mapping is stable across turns (same canonical name gives same alias).
- Fail closed: untranslatable names (collision, length overflow) are refused
  pre-dispatch with AdapterCapabilitiesError.
"""
from __future__ import annotations

import re
from typing import Dict, Optional, Tuple

# FreeInference/OpenAI function name grammar: must start with a letter.
_OPENAI_FUNCTION_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")


def is_provider_legal_name(name: str) -> bool:
    """Return whether `name` matches the provider function-name grammar."""
    if not isinstance(name, str):
        return False
    return bool(_OPENAI_FUNCTION_NAME_PATTERN.match(name))


def canonical_to_alias(canonical: str) -> str:
    """Deterministic alias: rewrite to a provider-legal name.

    This is the SINGLE decision point for the alias scheme.

    Examples:
        muse.write_file -> muse_write_file
        already_legal  -> already_legal (unchanged)
        9tool -> t_9tool
        _tool -> t__tool
    """
    if not canonical:
        return canonical
    # Dot-to-underscore replacement preserves length and readability.
    alias = canonical.replace('.', '_')
    # Any remaining illegal character becomes an underscore.
    alias = re.sub(r'[^A-Za-z0-9_-]', '_', alias)
    # A leading digit, underscore, or hyphen is illegal: prefix deterministically.
    if not alias or not alias[0].isalpha():
        alias = "t_" + alias
    return alias


class ToolNameTranslator:
    """Bidirectional tool-name translation with collision detection.
    
    Usage:
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        translator.add_canonical("already_legal")
        
        # Request side: get aliases
        alias = translator.get_alias("muse.write_file")  # "muse_write_file"
        
        # Response side: reverse lookup
        canonical = translator.get_canonical(alias)  # "muse.write_file"
    """
    
    def __init__(self) -> None:
        # Canonical name -> alias
        self._canonical_to_alias: Dict[str, str] = {}
        # Alias -> canonical name (for reverse lookup)
        self._alias_to_canonical: Dict[str, str] = {}
    
    def add_canonical(self, canonical: str) -> str:
        """Register a canonical name and return its alias.
        
        Raises AdapterCapabilitiesError if:
        - The canonical name is empty.
        - The canonical name would produce an alias that collides with
          another canonical name's alias.
        - The alias would exceed the length limit.
        - The alias is still not provider-legal after translation.
        """
        if not canonical:
            from gateway.providers.base import AdapterCapabilitiesError
            raise AdapterCapabilitiesError(
                "tool name is empty; refusing ambiguous request",
                feature="tools",
            )
        
        # Already registered: return cached alias
        if canonical in self._canonical_to_alias:
            return self._canonical_to_alias[canonical]
        
        # Already legal: check for collision before registering identity mapping
        if is_provider_legal_name(canonical):
            # Check if this legal name collides with another canonical's alias
            if canonical in self._alias_to_canonical:
                existing = self._alias_to_canonical[canonical]
                if existing != canonical:
                    from gateway.providers.base import AdapterCapabilitiesError
                    raise AdapterCapabilitiesError(
                        f"tool name {canonical!r} would collide with the alias "
                        f"for {existing!r}; refusing ambiguous request",
                        feature="tools",
                    )
            # Register identity mapping
            self._canonical_to_alias[canonical] = canonical
            self._alias_to_canonical[canonical] = canonical
            return canonical
        
        # Generate alias
        alias = canonical_to_alias(canonical)
        
        # Validate alias
        if len(alias) > 64:
            from gateway.providers.base import AdapterCapabilitiesError
            raise AdapterCapabilitiesError(
                f"tool name {canonical!r} translates to alias {alias!r} "
                f"({len(alias)} chars), exceeding the 64-character limit",
                feature="tools",
            )
        
        if not is_provider_legal_name(alias):
            from gateway.providers.base import AdapterCapabilitiesError
            raise AdapterCapabilitiesError(
                f"tool name {canonical!r} translates to alias {alias!r} "
                f"which is still not provider-legal (must match ^[A-Za-z][A-Za-z0-9_-]{{0,63}}$)",
                feature="tools",
            )
        
        # Check collision: another canonical name already claimed this alias
        if alias in self._alias_to_canonical:
            existing = self._alias_to_canonical[alias]
            if existing != canonical:
                from gateway.providers.base import AdapterCapabilitiesError
                raise AdapterCapabilitiesError(
                    f"tool name {canonical!r} and {existing!r} would both "
                    f"translate to alias {alias!r}; refusing ambiguous request",
                    feature="tools",
                )
        
        # Register
        self._canonical_to_alias[canonical] = alias
        self._alias_to_canonical[alias] = canonical
        return alias
    
    def get_alias(self, canonical: str) -> str:
        """Return the alias for a canonical name (must be registered)."""
        return self._canonical_to_alias.get(canonical, canonical)
    
    def get_canonical(self, alias: str) -> str:
        """Return the canonical name for an alias (reverse lookup)."""
        return self._alias_to_canonical.get(alias, alias)
    
    def translate_to_aliases(self, names: list) -> list:
        """Translate a list of canonical names to aliases."""
        return [self.get_alias(name) for name in names]
    
    def translate_to_canonical(self, names: list) -> list:
        """Translate a list of aliases to canonical names."""
        return [self.get_canonical(name) for name in names]
    
    def has_translations(self) -> bool:
        """Return whether any non-identity translations exist."""
        return any(
            canonical != alias
            for canonical, alias in self._canonical_to_alias.items()
        )
    
    def get_mapping(self) -> Dict[str, str]:
        """Return the canonical->alias mapping for inspection/logging."""
        return dict(self._canonical_to_alias)
