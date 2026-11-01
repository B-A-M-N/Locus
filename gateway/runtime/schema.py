"""Provider schema-pattern compatibility detection (read-only).

The gateway never rewrites caller validation semantics to satisfy a
provider. When a bound provider cannot represent a regular-expression
construct the caller used, the request is refused with a typed
incompatibility instead of being silently mutated (F-01).
"""
from __future__ import annotations

import json
import re
from typing import List

UNSUPPORTED_UNICODE_PROPERTY = re.compile(r"\\[pP]\{[^{}]+\}")

def _walk_schema_patterns(node, prefix: str, findings: List[str]) -> None:
    if isinstance(node, dict):
        pattern = node.get("pattern")
        if isinstance(pattern, str) and UNSUPPORTED_UNICODE_PROPERTY.search(pattern):
            shown = pattern if len(pattern) <= 80 else pattern[:77] + "..."
            findings.append(f"{prefix or '$'}: {shown!r}")
        for key, item in node.items():
            _walk_schema_patterns(item, f"{prefix}.{key}" if prefix else str(key), findings)
    elif isinstance(node, list):
        for index, item in enumerate(node):
            _walk_schema_patterns(item, f"{prefix}[{index}]", findings)


def find_unsupported_schema_patterns(body: bytes) -> List[str]:
    """Return ``location: value`` entries for tool-schema ``pattern``
    values using Unicode property escapes (``\\p{...}`` / ``\\P{...}``).

    Detection is read-only and scoped to tool schemas: ``tools[*]``
    ``function.parameters`` / ``input_schema`` subtrees. Non-JSON bodies,
    bodies without tool schemas, and payloads carrying the ``safeguards``
    classifier marker are never findings. Callers decide compatibility;
    this function never mutates the body.
    """
    try:
        request = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return []
    if not isinstance(request, dict):
        return []
    # Claude Code's server-side auto-mode review is an open protocol field.
    # Keep classifier payloads exempt from schema opinions entirely.
    if "safeguards" in request:
        return []
    findings: List[str] = []
    tools = request.get("tools")
    if not isinstance(tools, list):
        return []
    for index, tool in enumerate(tools):
        if not isinstance(tool, dict):
            continue
        function = tool.get("function")
        schemas = []
        if isinstance(function, dict) and isinstance(function.get("parameters"), dict):
            schemas.append(function["parameters"])
        if isinstance(tool.get("input_schema"), dict):
            schemas.append(tool["input_schema"])
        for schema in schemas:
            _walk_schema_patterns(
                schema, f"tools[{index}]", findings)
    return findings
