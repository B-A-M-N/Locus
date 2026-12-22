"""Workflow contract: trusted jobs must use the identical environment-scoped
credential, an immutable dependency pin and ``persist-credentials: false``.

The private guard mirror is reachable ONLY through
``RUNAWAY_GUARD_MIRROR_TOKEN_ENV``, defined exclusively on the protected
``trusted-guard`` environment. A trusted job that references a repository-level
secret, a mutable ref, or persists the checkout credential re-opens the
December-20 exposure (review: artifact leakage of the private guard source).
This contract pins all three properties in BOTH workflows so a future edit
cannot silently regress them.
"""

import re
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
TRUSTED_WORKFLOWS = ("ci.yml", "release-qualification.yml")
SECRET_NAME = "RUNAWAY_GUARD_MIRROR_TOKEN_ENV"
HEX40 = re.compile(r"[a-f0-9]{40}")


def _load_workflow(name: str) -> str:
    return (WORKFLOWS / name).read_text(encoding="utf-8")


def _trusted_checkout_blocks(source: str) -> list[tuple[int, str]]:
    """Yield (line_no, block_text) for each pinned-guard checkout step.

    A block starts at the ``Check out the pinned private dependency`` step
    and extends through the end of that ``with:`` mapping (the first line
    that returns to column 0 indentation after it).
    """
    lines = source.splitlines()
    blocks: list[tuple[int, str]] = []
    for i, line in enumerate(lines):
        if "Check out the pinned private dependency" not in line:
            continue
        block_lines: list[str] = []
        for follow in lines[i:]:
            if block_lines and follow and not follow[0].isspace():
                break
            block_lines.append(follow)
        blocks.append((i + 1, "\n".join(block_lines)))
    return blocks


class WorkflowCredentialContract(unittest.TestCase):
    def test_every_trusted_workflow_exists(self):
        for name in TRUSTED_WORKFLOWS:
            self.assertTrue(
                (WORKFLOWS / name).is_file(),
                f"trusted workflow {name} is missing",
            )

    def test_pinned_guard_checkout_uses_environment_secret(self):
        for name in TRUSTED_WORKFLOWS:
            source = _load_workflow(name)
            blocks = _trusted_checkout_blocks(source)
            self.assertTrue(
                blocks, f"{name}: pinned-guard checkout step not found"
            )
            for line_no, block in blocks:
                self.assertIn(
                    f"secrets.{SECRET_NAME}",
                    block,
                    f"{name}:{line_no}: trusted guard checkout must reference "
                    f"the environment-scoped secret {SECRET_NAME}; a "
                    "repository-level secret reference is reachable outside "
                    "the protected environment (Dec-20 exposure contract)",
                )
                self.assertNotIn(
                    "secrets.RUNAWAY_GUARD_MIRROR_TOKEN\n", block
                    if block.endswith("\n") else block + "\n",
                    f"{name}:{line_no}: repository-level mirror token "
                    "reference is forbidden in trusted jobs",
                )

    def test_pinned_guard_checkout_pins_immutable_commit(self):
        for name in TRUSTED_WORKFLOWS:
            source = _load_workflow(name)
            for line_no, block in _trusted_checkout_blocks(source):
                self.assertIn(
                    "ref: ${{ steps.guard_pin.outputs.sha }}",
                    block,
                    f"{name}:{line_no}: guard checkout must pin the resolved "
                    "40-hex commit, never a mutable ref",
                )
                self.assertTrue(
                    '[[ "$pin" =~ ^[a-f0-9]{40}$ ]]' in source
                    or HEX40.search(block),
                    f"{name}: the pin must be validated as a 40-hex commit "
                    "before checkout",
                )

    def test_pinned_guard_checkout_never_persists_credentials(self):
        for name in TRUSTED_WORKFLOWS:
            source = _load_workflow(name)
            for line_no, block in _trusted_checkout_blocks(source):
                self.assertIn(
                    "persist-credentials: false",
                    block,
                    f"{name}:{line_no}: the guard checkout MUST disable "
                    "credential persistence; a persisted token in the runner "
                    "filesystem re-opens credential disclosure through job "
                    "logs or artifacts",
                )

    def test_guard_is_never_archived_or_uploaded(self):
        for name in TRUSTED_WORKFLOWS:
            source = _load_workflow(name)
            self.assertNotRegex(
                source,
                r"tar\s+.*runaway_guard",
                f"{name}: archiving the guard checkout is forbidden",
            )
            # The Dec-20 exposure was the guard SOURCE published as a
            # workflow artifact. Evidence uploads are limited to the two
            # qualification JSON files; any upload path naming the guard
            # directory or wheel is forbidden.
            for upload in re.finditer(
                r"actions/upload-artifact[^\n]*\n(?:[ ]+[^\n]*\n)*",
                source,
            ):
                block = upload.group(0)
                self.assertNotIn(
                    "runaway_guard",
                    block,
                    f"{name}: an artifact upload may never include guard "
                    "bytes (source, wheel or archive)",
                )
            self.assertNotIn(
                "path: runaway_guard*",
                source,
                f"{name}: guard paths are never uploaded as artifacts",
            )


if __name__ == "__main__":
    unittest.main()
