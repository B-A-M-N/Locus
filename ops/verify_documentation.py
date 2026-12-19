"""Report configuration drift between the code and the operator documentation.

This is a READ-ONLY consistency check. It performs no network calls, reads
no credentials, and writes nothing. It answers one question: is there a
setting that the gateway reads but that the operator documentation never
mentions?

The check deliberately distinguishes two kinds of finding:

- A gateway-level setting (read under ``gateway/``) that no documentation
  mentions is a genuine documentation gap: an operator cannot discover it.
- A tooling setting (read only under ``ops/``, ``verify/`` or
  ``benchmarks/``) is internal to the repository's own harnesses and is
  reported separately as informational, not as a defect.

Legacy aliases (``FI_GW_*``, ``FI_GATEWAY_*``) are documented only as
compatibility aliases. The canonical ``LOCUS_*`` name is what the operator
sets; an alias that is accepted but not separately documented is expected
and is not reported.
"""

import pathlib
import re
import sys

REPO = pathlib.Path(__file__).resolve().parents[1]

#: Directories whose settings belong to the repository's own tooling.
TOOLING_DIRS = ("ops", "verify", "benchmarks")

#: Directories whose settings belong to the running gateway.
GATEWAY_DIRS = ("gateway",)

_NAME = r"(LOCUS_[A-Z0-9_]+|FI_GW_[A-Z0-9_]+|FI_GATEWAY_[A-Z0-9_]+)"
_ENVIRON_RE = re.compile(r"os\.environ(?:\.get)?\(\s*[\"']" + _NAME + r"[\"']")
_GETENV_RE = re.compile(r"os\.getenv\(\s*[\"']" + _NAME + r"[\"']")
# The gateway's PRIMARY environment reader is ``gateway_env()``, which takes
# either a bare SUFFIX ("PORT", "OPERATIONAL_VIEWS") or a full name. A bare
# suffix resolves to the canonical ``LOCUS_<SUFFIX>`` with the legacy
# ``FI_GW_``/``FI_GATEWAY_`` spellings accepted as aliases. Scanning only
# raw os.environ reads would miss the large majority of settings the
# gateway actually reads.
_GATEWAY_ENV_RE = re.compile(
    r"gateway_env\(\s*(?:[\"'](?P<quoted>" + _NAME + r"|[A-Z][A-Z0-9_]*)[\"']"
    r"|(?P<bare>[A-Z][A-Z0-9_]*))"
    r"(?:\s*,\s*(?P<default>[^(),]*?))?(?:\s*,[^()]*)?\s*\)")

#: A default that is itself a resolver call: the setting INHERITS another
#: setting's value when it is unset. ``gateway_env("COOLDOWN_MAX_SECONDS",
#: gateway_env("COOLDOWN_MAX", "120"))`` means the effective default is
#: whatever COOLDOWN_MAX defaults to -- 120 -- not "unset".
_INHERITED_DEFAULT_RE = re.compile(
    r"gateway_env\(\s*[\"'](?P<name>" + _NAME + r"|[A-Z][A-Z0-9_]*)[\"']"
    r"\s*,\s*gateway_env\(\s*[\"'](?P<parent>" + _NAME + r"|[A-Z][A-Z0-9_]*)[\"']"
    r"(?:\s*,\s*(?P<parent_default>[^(),]*?))?\s*\)\s*\)")
_DOCUMENTED_RE = re.compile(r"\b" + _NAME + r"\b")


def _read(path: pathlib.Path) -> str:
    try:
        return path.read_text(errors="replace")
    except OSError:
        return ""


def _canonical_from_resolver(suffix: str) -> str:
    """Map a ``gateway_env()`` argument to its canonical ``LOCUS_*`` name.

    ``gateway_env`` accepts a bare suffix ("PORT") or a full name
    ("LOCUS_PORT"). A bare suffix resolves to ``LOCUS_<SUFFIX>`` through the
    canonical-first resolver.
    """
    name = suffix.strip()
    if not name:
        return ""
    if name.startswith(("LOCUS_", "FI_GW_", "FI_GATEWAY_")):
        return name
    return "LOCUS_" + name


def _module_constants():
    """Map every module constant that holds a setting name to that name.

    ``ENABLE_ENV = "LOCUS_CREDENTIAL_MANAGER"`` means a reader that
    passes ``ENABLE_ENV`` reads ``LOCUS_CREDENTIAL_MANAGER``. Resolving
    the constant is what keeps the checker from reporting a
    non-existent ``LOCUS_ENABLE_ENV``.
    """
    constants: dict[str, str] = {}
    for path in sorted((REPO / "gateway").rglob("*.py")):
        text = _read(path)
        for match in re.finditer(
                r"^([A-Z_][A-Z0-9_]*)\s*=\s*[\"']([A-Z][A-Z0-9_]*)[\"']",
                text, re.M):
            constants.setdefault(match.group(1), match.group(2))
    return constants


def _settings_in(directory: str):
    """Settings read by Python files under ``directory``, with their readers."""
    found: dict[str, set[str]] = {}
    base = REPO / directory
    if not base.is_dir():
        return found
    constants = _module_constants()
    for path in sorted(base.rglob("*.py")):
        rel = path.relative_to(REPO)
        if path.name.startswith("test_"):
            continue
        text = _read(path)
        for pattern in (_ENVIRON_RE, _GETENV_RE):
            for match in pattern.finditer(text):
                found.setdefault(match.group(1), set()).add(str(rel))
        for match in _GATEWAY_ENV_RE.finditer(text):
            quoted = match.group("quoted")
            bare = match.group("bare")
            if quoted:
                name = _canonical_from_resolver(quoted)
            else:
                name = constants.get(bare, "")
                if not name:
                    continue
            found.setdefault(name, set()).add(str(rel))
    return found


def code_defaults():
    """Map each gateway setting to the LITERAL default the code applies.

    Only literal defaults are collected: a setting read as
    ``gateway_env("X", "value")`` has a default an operator can rely on.
    A setting whose default is a computed expression has no single
    literal default and is deliberately skipped rather than guessed.

    The setting NAME may be a literal or a module constant
    (``gateway_env(PASSTHROUGH_ENV_VAR, "")``), so constant assignments
    are resolved first.
    """
    constants = _module_constants()

    defaults: dict[str, str] = {}
    conflicting: set[str] = set()
    for path in sorted((REPO / "gateway").rglob("*.py")):
        if path.name.startswith("test_"):
            continue
        text = _read(path)
        for match in _GATEWAY_ENV_RE.finditer(text):
            quoted = match.group("quoted")
            bare = match.group("bare")
            if quoted:
                name = _canonical_from_resolver(quoted)
            else:
                # A module constant holds the FULL setting name.
                name = constants.get(bare, "")
                if not name:
                    continue
            default = (match.group("default") or "").strip()
            if not (default.startswith('"') or default.startswith("'")):
                continue
            value = default[1:-1]
            if name in defaults and defaults[name] != value:
                conflicting.add(name)
            defaults.setdefault(name, value)

    # A setting whose default is another resolver call INHERITS that
    # setting's default. Record the inherited value so the README cannot
    # claim the setting is "unset" when the code actually applies the
    # parent's value.
    for path in sorted((REPO / "gateway").rglob("*.py")):
        if path.name.startswith("test_"):
            continue
        text = _read(path)
        for match in _INHERITED_DEFAULT_RE.finditer(text):
            name = _canonical_from_resolver(match.group("name"))
            parent_default = (match.group("parent_default") or "").strip()
            if not (parent_default.startswith('"')
                    or parent_default.startswith("'")):
                continue
            value = parent_default[1:-1]
            if name in defaults and defaults[name] != value:
                conflicting.add(name)
            defaults.setdefault(name, value)

    for name in conflicting:
        defaults.pop(name, None)
    return defaults


#: A README table row: | `LOCUS_X` | default | description |
_DOCUMENTED_DEFAULT_RE = re.compile(
    r"^\|\s*`(?P<name>" + _NAME + r")`\s*\|(?P<default>[^|]*)\|",
    re.M)


def documented_default(readme_text, name):
    """The default the README states for ``name``, or None if not stated."""
    for match in _DOCUMENTED_DEFAULT_RE.finditer(readme_text):
        if match.group("name") != name:
            continue
        value = match.group("default").strip()
        if value.startswith("`") and value.endswith("`"):
            value = value[1:-1]
        return value.strip()
    return None


#: README annotations for "the code's default is the empty string".
_EMPTY_DEFAULT_ANNOTATIONS = {
    "", "(unset)", "(empty)", "unset", "''", '""', "(auto)",
}

#: README annotations for a numeric default of zero that the README
#: qualifies with "(unset)": the code's literal default IS "0", and the
#: README says so in words.
_ZERO_UNSET_ANNOTATIONS = {
    "0 (unset)",
}

#: README annotations that DESCRIBE a derived default rather than state a
#: literal one. A derived default has no single literal to compare
#: against, so the check asserts only that the code's default is empty
#: (the derivation happens on top of an unset value).
_DERIVED_DEFAULT_ANNOTATIONS = {
    "state-directory default",
    "~/.local/state/locus/credentials",
    "bundled launcher sets `1` unless an explicit compatibility override is set",
}

#: README annotations for a boolean that is OFF unless the operator sets it.
#: The code's literal default is the empty string; the README states the
#: effective value ("0", meaning disabled).
_OFF_BY_DEFAULT_ANNOTATIONS = {
    "0",
}


def defaults_agree(documented, code_default):
    """Does the documented default describe the code's default?

    ``(unset)``/``(empty)``/``0 (unset)`` all describe an empty code
    default. Anything else must match the code's literal exactly, so a
    documented value can never drift away from the real one.
    """
    documented = str(documented).strip()
    code_default = "" if code_default is None else str(code_default)
    if documented.lower() in _DERIVED_DEFAULT_ANNOTATIONS:
        # A derived default must still start from an unset value.
        return not code_default
    if not code_default:
        if documented.lower() in _EMPTY_DEFAULT_ANNOTATIONS:
            return True
        if documented.lower() in _OFF_BY_DEFAULT_ANNOTATIONS:
            # A flag that is off by default: the code default is unset
            # and the effective value is disabled.
            return True
        return False
    if documented.lower() in _EMPTY_DEFAULT_ANNOTATIONS:
        return False
    if documented.lower() in _ZERO_UNSET_ANNOTATIONS:
        return code_default == "0"
    if documented.lower() in _OFF_BY_DEFAULT_ANNOTATIONS:
        return code_default in ("0", "false", "False")
    return documented == code_default


def _documented_names():
    """Names mentioned by the operator-facing documentation."""
    paths = [REPO / "README.md"]
    paths += sorted((REPO / "ops").glob("*.md"))
    paths += sorted((REPO / "docs").rglob("*.md"))
    names: set[str] = set()
    for path in paths:
        names.update(_DOCUMENTED_RE.findall(_read(path)))
    return names


def analyze():
    gateway = _settings_in("gateway")
    tooling: dict[str, set[str]] = {}
    for directory in TOOLING_DIRS:
        for name, readers in _settings_in(directory).items():
            tooling.setdefault(name, set()).update(readers)

    documented = _documented_names()

    # A gateway setting is documented if EITHER its canonical name or any
    # accepted alias is mentioned. The canonical-first resolver accepts the
    # legacy spellings, so mentioning the canonical name is what matters.
    def is_documented(name: str) -> bool:
        if name in documented:
            return True
        if name.startswith("FI_GW_"):
            canonical = "LOCUS_" + name[len("FI_GW_"):]
            if canonical in documented:
                return True
        if name.startswith("FI_GATEWAY_"):
            canonical = "LOCUS_" + name[len("FI_GATEWAY_"):]
            if canonical in documented:
                return True
        return False

    undocumented_gateway = {
        name: sorted(readers)
        for name, readers in sorted(gateway.items())
        if not is_documented(name)
    }
    undocumented_tooling = {
        name: sorted(readers)
        for name, readers in sorted(tooling.items())
        if not is_documented(name)
    }
    return undocumented_gateway, undocumented_tooling


def main() -> int:
    undocumented_gateway, undocumented_tooling = analyze()

    print("Configuration drift check (read-only)")
    print("")
    if undocumented_gateway:
        print("UNDOCUMENTED GATEWAY SETTINGS (defect):")
        for name, readers in undocumented_gateway.items():
            print("  %-44s %s" % (name, ", ".join(readers)))
    else:
        print("UNDOCUMENTED GATEWAY SETTINGS: none")
    print("")
    if undocumented_tooling:
        print("UNDOCUMENTED TOOLING SETTINGS (informational):")
        for name, readers in undocumented_tooling.items():
            print("  %-44s %s" % (name, ", ".join(readers)))
    else:
        print("UNDOCUMENTED TOOLING SETTINGS: none")

    if undocumented_gateway:
        print("")
        print("DRIFT: %d gateway setting(s) are read but never documented."
              % len(undocumented_gateway))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
