#!/usr/bin/env python3
"""check_repository_layout — enforce LOC-R22 structural repository invariants.

Stdlib-only check (compatible with verify/run_all.py and frozen snapshots):
1. No root-level Python test modules (test_*.py must live under tests/).
2. No tracked generated ELF executables (e.g. concurrency/concurrencyd).
3. Every Python package under gateway/ is registered in pyproject.toml.
4. Every test path declared in ops/test_impact.py exists on disk.
5. Only approved root-level Markdown files exist at repository root.
"""
from __future__ import annotations

import os
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

APPROVED_ROOT_MD = frozenset({
    "AGENTS.md",
    "CONTRIBUTING.md",
    "README.md",
    "SECURITY.md",
})

ELF_MAGIC = b"\x7fELF"


def _repo_files() -> list[str]:
    """Return tracked files via git ls-files, or fall back to filesystem walk."""
    try:
        proc = subprocess.run(
            ["git", "ls-files"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.splitlines()
    except OSError:
        pass
    found: list[str] = []
    skip_dirs = {
        ".git", ".qualification", ".venv", ".venv-smoke", ".venv-314t",
        ".venv-315t", "venv", "build", "dist", "__pycache__", ".pytest_cache",
        ".gocache-unit-test", ".gocache-work", ".worktrees",
    }
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs and not d.startswith(".")]
        rel_dir = pathlib.Path(dirpath).relative_to(ROOT)
        for name in filenames:
            rel = str(rel_dir / name) if str(rel_dir) != "." else name
            found.append(rel.replace("\\", "/"))
    return sorted(found)


def _declared_setuptools_packages() -> set[str]:
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    match = re.search(r"packages\s*=\s*\[(.*?)\]", text, re.S)
    if not match:
        return set()
    return set(re.findall(r'"([^"]+)"', match.group(1)))


def _actual_gateway_packages() -> set[str]:
    pkgs: set[str] = set()
    gw = ROOT / "gateway"
    for init_file in gw.rglob("__init__.py"):
        if "__pycache__" in init_file.parts:
            continue
        rel = init_file.parent.relative_to(ROOT)
        pkgs.add(".".join(rel.parts))
    return pkgs


def main() -> int:
    errors: list[str] = []
    files = _repo_files()

    # 1. No root-level test_*.py modules.
    root_tests = [
        p for p in files
        if "/" not in p and p.startswith("test_") and p.endswith(".py")
    ]
    if root_tests:
        errors.append(
            f"root-level test modules forbidden (move under tests/): {', '.join(sorted(root_tests)[:10])}"
        )

    # 2. No tracked ELF executables (such as concurrency/concurrencyd).
    elf_files: list[str] = []
    for p in files:
        fp = ROOT / p
        if not fp.is_file() or fp.is_symlink():
            continue
        try:
            with fp.open("rb") as fh:
                if fh.read(4) == ELF_MAGIC:
                    elf_files.append(p)
        except OSError:
            continue
    if elf_files:
        errors.append(
            f"tracked generated ELF binaries forbidden: {', '.join(sorted(elf_files))}"
        )

    # 3. Every Python package under gateway/ is registered in pyproject.toml.
    declared = _declared_setuptools_packages()
    actual = _actual_gateway_packages()
    unregistered = sorted(actual - declared)
    if unregistered:
        errors.append(
            f"unregistered gateway packages in pyproject.toml: {', '.join(unregistered)}"
        )

    # 4. Every test path declared in ops/test_impact.py exists on disk.
    from ops import test_impact
    missing_impact: list[str] = []
    for group_name, spec in test_impact.GROUPS.items():
        for test_path in spec.get("tests", ()):
            if not (ROOT / test_path).is_file():
                missing_impact.append(f"{group_name}:{test_path}")
    if missing_impact:
        errors.append(
            f"missing ops/test_impact.py paths: {', '.join(missing_impact[:10])}"
        )

    # 5. Approved root-level Markdown files only.
    unapproved_root_md = sorted(
        p for p in files
        if "/" not in p and p.endswith(".md") and p not in APPROVED_ROOT_MD
    )
    if unapproved_root_md:
        errors.append(
            f"unapproved root-level Markdown files (move under docs/): {', '.join(unapproved_root_md)}"
        )

    if errors:
        print("CHECK repository-layout: FAIL")
        for err in errors:
            print(f"  - {err}")
        return 1

    print(
        f"CHECK repository-layout: PASS "
        f"(0 root tests, 0 tracked ELF binaries, {len(actual)} gateway packages registered, "
        f"{len(APPROVED_ROOT_MD)} root docs)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
