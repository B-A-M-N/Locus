#!/usr/bin/env python3
"""Check that every documented setting is actually READ.

``check_configuration_documentation.py`` checks one direction: a setting
the gateway reads must be documented. This check checks the other
direction: a setting the README documents must be read by the code.

A documented name that nothing reads is worse than an undocumented
setting. An operator who sets it believes the behaviour is configured;
the runtime ignores the value and proceeds with its default. The
failure is silent in the direction that matters -- the operator sees no
error, only the behaviour they asked for not happening. The README's
status-key example was exactly this: it showed ``$LOCUS_STATUS_KEY``
where the code reads ``LOCUS_STATUS_API_KEY``, so following the example
left the control plane unconfigured (it fails closed, which at least
refuses, but the operator cannot tell why).

Read-only: it reads the README and the runtime source and writes
nothing. It makes no network call and reads no credential.
"""
from __future__ import annotations

import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
README = os.path.join(ROOT, "README.md")
SOURCE_DIRS = (os.path.join(ROOT, "gateway"), os.path.join(ROOT, "ops"))
SOURCE_FILES = ("fi_gateway.py", "locus_gateway.py")

NAME_RE = re.compile(r"\bLOCUS_[A-Z0-9_]+\b")


def _read(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            return handle.read()
    except OSError:
        return ""


def _corpus() -> str:
    texts = []
    for base in SOURCE_DIRS:
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = [d for d in dirnames
                           if d not in ("__pycache__", ".git")]
            for name in sorted(filenames):
                if name.endswith(".py"):
                    texts.append(_read(os.path.join(dirpath, name)))
    for name in SOURCE_FILES:
        path = os.path.join(ROOT, name)
        if os.path.exists(path):
            texts.append(_read(path))
    return "\n".join(texts)


def _read_directly(corpus: str, name: str) -> bool:
    """The code reads this exact name."""
    return name in corpus


def _read_through_resolver(corpus: str, name: str) -> bool:
    """The code reads this name's suffix through the canonical resolver.

    ``gateway_env`` resolves the canonical spelling first and the legacy
    spelling second, so a resolver read of the suffix honors the
    documented name.
    """
    suffix = name[len("LOCUS_"):]
    return bool(re.search(r"gateway_env\(\s*[\"']%s[\"']" % re.escape(suffix),
                          corpus))


def _read_through_state_path_resolver(corpus: str, name: str) -> bool:
    """Recognize settings resolved through ``gateway.state_paths``.

    State-path settings are intentionally read by the canonical helper rather
    than by each store. The helper receives the documented suffix as an
    argument to ``_configured_path`` and delegates environment lookup to
    ``gateway_env``.
    """
    suffix = name[len("LOCUS_"):]
    return bool(re.search(r"_configured_path\(\s*[\"']%s[\"']" % re.escape(suffix),
                          corpus))


def _read_as_environment_family(corpus: str, name: str) -> bool:
    """The name is one instance of a family the code builds at run time.

    The per-environment provider key follows ``LOCUS_<ENV>_API_KEY``:
    the code derives the environment's spelling, so the documented name
    is honored for the environment it names and never read literally.
    """
    suffix = name[len("LOCUS_"):]
    if not suffix.endswith("API_KEY"):
        return False
    return any(other.endswith(suffix)
               for other in set(re.findall(r"LOCUS_[A-Z0-9_]+", corpus)))


def main() -> int:
    readme = _read(README)
    if not readme:
        print("CHECK documented-settings-are-read: FAIL")
        print("  %s is not readable" % README)
        return 1
    corpus = _corpus()
    documented = sorted(set(NAME_RE.findall(readme)))

    unread = []
    for name in documented:
        if (_read_directly(corpus, name)
                or _read_through_resolver(corpus, name)
                or _read_through_state_path_resolver(corpus, name)
                or _read_as_environment_family(corpus, name)):
            continue
        unread.append(name)

    if unread:
        print("CHECK documented-settings-are-read: FAIL")
        for name in unread:
            print("  documented setting the runtime never reads: %s" % name)
        return 1

    print("CHECK documented-settings-are-read: PASS "
          "(%d documented setting(s), all read by the runtime)"
          % len(documented))
    return 0


if __name__ == "__main__":
    sys.exit(main())
