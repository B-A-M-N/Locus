"""The installer's activation must never report a false success.

The installer activates a release through TWO paths: the `current`
symlink (which selects the active release) and the fixed binary link
(which is what the sidecar is started through). The activation function
is invoked inside an `if`, where `set -e` is SUSPENDED -- so an
unchecked `mv` failure was silently ignored and the function ended by
returning success. A release that was never activated was reported as
activated, and the fixed binary path could be left pointing at nothing.

These tests EXECUTE THE REAL FUNCTION, extracted from the shipped
installer, in temporary non-production directories, with the `ln` and
`mv` calls shimmed so a specific step can fail. Every failure asserts
the exact observable state of BOTH paths -- not merely that an error
string appeared.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import textwrap

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
INSTALLER = os.path.join(ROOT, "ops", "install_locus_release.sh")

#: The markers that delimit the activation code in the shipped installer.
#
# The START marker is the section header that introduces the activation
# code. It is matched loosely so the extraction still works against a
# reverted (original) activation: the test must be able to run the
# OLD code to prove the regression detects it.
_ACT_START = "# ---- activat"
_ACT_END = "# ---- units"


def _activation_source() -> str:
    """The REAL activation code, extracted from the shipped installer."""
    with open(INSTALLER, "r", encoding="utf-8") as fh:
        src = fh.read()
    start = src.index(_ACT_START)
    end = src.index(_ACT_END)
    return src[start:end]


def _shim(dirname: str, name: str, env_var: str) -> str:
    """A shim for a filesystem command that can be told to fail.

    The shim consults an environment variable holding GLOB patterns. A
    command whose LAST argument matches one of them fails with the
    injected error; everything else is passed through to the real
    command.
    """
    path = os.path.join(dirname, name)
    # The REAL command is resolved to an absolute path. Calling it by
    # NAME would resolve back through PATH to this shim, and the shim
    # would call itself forever.
    real = shutil.which(name, path=os.environ.get("PATH", ""))
    assert real, "the real %s must be on PATH" % name
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent("""\
            #!/bin/sh
            # An injected-failure shim for the installer's activation test.
            _last=""
            for _a in "$@"; do _last="$_a"; done
            _spec="${%s:-}"
            if [ -n "$_spec" ]; then
                _found=0
                # The patterns are read LINE BY LINE, so a glob is not
                # subject to pathname expansion: an unquoted word list
                # would expand `*/concurrencyd` against the CURRENT
                # directory and silently stop matching.
                while IFS= read -r _pat; do
                    [ -n "$_pat" ] || continue
                    case "$_last" in
                        $_pat) _found=1; break ;;
                    esac
                done <<EOF
            $_spec
            EOF
                if [ "$_found" -eq 1 ]; then
                    echo "injected %s failure: $_last" >&2
                    exit 1
                fi
            fi
            exec %s "$@"
            """) % (env_var, name, real))
    os.chmod(path, 0o755)
    return path


def _harness(tmp_path, *, fail_ln="", fail_mv="", fail_rm=""):
    """Build a runnable harness around the REAL activation function.

    The harness points PREFIX/RELEASES/CURRENT/BIN at temporary paths,
    so no production path is ever touched.
    """
    work = tmp_path / "install"
    prefix = work / "prefix"
    releases = prefix / "releases"
    bindir = work / "bin"
    shims = work / "shims"
    releases.mkdir(parents=True)
    bindir.mkdir(parents=True)
    shims.mkdir(parents=True)

    for spec, name, var in ((fail_ln, "ln", "LOCUS_FAIL_LN"),
                             (fail_mv, "mv", "LOCUS_FAIL_MV"),
                             (fail_rm, "rm", "LOCUS_FAIL_RM")):
        if spec:
            _shim(str(shims), name, var)

    script = work / "activate.sh"
    with open(script, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent("""\
            #!/bin/sh
            set -eu
            PREFIX=%(prefix)s
            RELEASES=%(releases)s
            CURRENT=$PREFIX/current
            BIN=%(bin)s
            LEGACY_BACKUP=""
            %(code)s
            # The status is captured EXPLICITLY: `set -e` would abort
            # the harness before the status could be reported.
            _st=0
            activate_release "$1" || _st=$?
            echo "ACTIVATION_STATUS=$_st"
            """) % {
            "prefix": prefix,
            "releases": releases,
            "bin": bindir / "concurrencyd",
            "code": _activation_source(),
        })
    os.chmod(script, 0o755)

    env = dict(os.environ)
    env["PATH"] = str(shims) + os.pathsep + env.get("PATH", "")
    env["LOCUS_FAIL_LN"] = fail_ln
    env["LOCUS_FAIL_MV"] = fail_mv
    env["LOCUS_FAIL_RM"] = fail_rm
    return {"work": work, "prefix": prefix, "releases": releases,
            "current": prefix / "current", "bin": bindir / "concurrencyd",
            "script": script, "env": env}


def _run(harness, release_id):
    proc = subprocess.run(
        ["sh", str(harness["script"]), release_id],
        capture_output=True, text=True, check=False, env=harness["env"])
    status = None
    for line in proc.stdout.splitlines():
        if line.startswith("ACTIVATION_STATUS="):
            status = int(line.split("=", 1)[1])
    return proc, status


def _make_release(releases, release_id):
    """A release directory carrying an executable, as a real one does."""
    target = releases / release_id
    (target / "bin").mkdir(parents=True, exist_ok=True)
    exe = target / "bin" / "concurrencyd"
    exe.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(exe, 0o755)
    return target


def _current_target(harness):
    path = harness["current"]
    if not path.is_symlink():
        return None
    return os.readlink(str(path))


def _bin_target(harness):
    path = harness["bin"]
    if not path.is_symlink():
        return None
    return os.readlink(str(path))


def _leftovers(harness):
    """Temporary activation artefacts that must never survive."""
    return sorted(p.name for p in harness["prefix"].iterdir()
                  if p.name.startswith(".current."))


# ---- a successful managed upgrade ---------------------------------------

def test_a_managed_release_upgrade_activates(tmp_path):
    """A MANAGED upgrade swaps `current` and leaves the link alone.

    MANAGED means the binary link already resolves through `current`,
    so there is only ONE path to change.
    """
    h = _harness(tmp_path)
    _make_release(h["releases"], "r1")
    _make_release(h["releases"], "r2")
    os.symlink("releases/r1", str(h["current"]))
    os.symlink(str(h["current"]) + "/bin/concurrencyd", str(h["bin"]))

    proc, status = _run(h, "r2")
    assert status == 0, proc.stdout + proc.stderr
    assert _current_target(h) == "releases/r2", (
        "the active release must be the new one; got %r"
        % _current_target(h))
    assert _bin_target(h) == str(h["current"]) + "/bin/concurrencyd", (
        "the managed link must still resolve through `current`")
    assert h["bin"].exists(), "the sidecar link must resolve to an executable"
    assert not _leftovers(h), "no temporary artefacts may survive"


# ---- the `current` path fails -------------------------------------------

def test_a_current_symlink_creation_failure_refuses_activation(tmp_path):
    """A failed `ln` for `current` must refuse the activation."""
    h = _harness(tmp_path, fail_ln="*/.current.*")
    _make_release(h["releases"], "r1")

    proc, status = _run(h, "r1")
    assert status not in (0, None), (
        "a failed activation must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert _current_target(h) is None, (
        "`current` must not exist when its link could not be created")
    assert not h["bin"].exists(), (
        "no binary link may be created when the activation failed")
    assert not _leftovers(h), "no temporary artefacts may survive"


def test_a_current_symlink_rename_failure_refuses_activation(tmp_path):
    """A failed `mv` for `current` must refuse the activation.

    This is the reviewer's Case A: the rename fails, and the OLD code
    reported success while leaving `current` absent and the binary link
    DANGLING.
    """
    h = _harness(tmp_path, fail_mv="*/current")
    _make_release(h["releases"], "r1")

    proc, status = _run(h, "r1")
    assert status not in (0, None), (
        "a failed rename must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert _current_target(h) is None, "`current` must not exist"
    assert not h["bin"].exists(), (
        "the binary link must NOT be created after a failed activation: "
        "it would dangle")
    assert not _leftovers(h), "no temporary artefacts may survive"


def test_a_current_rename_failure_leaves_the_previous_release_active(tmp_path):
    """A MANAGED upgrade that fails keeps the PREVIOUS release active."""
    h = _harness(tmp_path, fail_mv="*/current")
    _make_release(h["releases"], "r1")
    _make_release(h["releases"], "r2")
    os.symlink("releases/r1", str(h["current"]))
    os.symlink(str(h["current"]) + "/bin/concurrencyd", str(h["bin"]))

    proc, status = _run(h, "r2")
    assert status not in (0, None), (
        "a failed rename must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert _current_target(h) == "releases/r1", (
        "the previous release must remain active; got %r"
        % _current_target(h))
    assert h["bin"].exists(), "the managed link must still resolve"


# ---- the binary path fails ----------------------------------------------

def test_a_binary_link_creation_failure_restores_the_previous_state(tmp_path):
    """A failed `ln` for the binary link must restore `current`.

    The first path already changed, so the recorded prior state must be
    restored rather than left half-activated.
    """
    h = _harness(tmp_path, fail_ln="*/concurrencyd.new.*")
    _make_release(h["releases"], "r1")

    proc, status = _run(h, "r1")
    assert status not in (0, None), (
        "a failed activation must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert _current_target(h) is None, (
        "`current` must be restored to its prior state (absent); got %r"
        % _current_target(h))
    assert not h["bin"].exists(), (
        "no binary link may exist after a failed activation")
    assert not _leftovers(h), "no temporary artefacts may survive"


def test_a_binary_link_rename_failure_during_first_installation(tmp_path):
    """A failed binary-link rename in a FRESH install restores `current`.

    This is the reviewer's Case B: the `current` switch succeeded, the
    final executable-link rename failed, and the OLD code still reported
    success.
    """
    h = _harness(tmp_path, fail_mv="*/concurrencyd")
    _make_release(h["releases"], "r1")

    proc, status = _run(h, "r1")
    assert status not in (0, None), (
        "a failed activation must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert _current_target(h) is None, (
        "`current` must be restored to absent after the failed cutover; "
        "got %r" % _current_target(h))
    assert not h["bin"].exists(), (
        "the binary link must not exist after a failed cutover")
    assert not _leftovers(h), "no temporary artefacts may survive"


def test_a_binary_link_rename_failure_during_legacy_migration(tmp_path):
    """A failed binary-link rename in a LEGACY migration restores the
    legacy executable.

    The legacy executable is real rollback material: the failed cutover
    must leave it in place, not replace it with a dangling link.
    """
    h = _harness(tmp_path, fail_mv="*/concurrencyd")
    _make_release(h["releases"], "r1")
    legacy = h["bin"]
    legacy.write_text("#!/bin/sh\n# legacy\n", encoding="utf-8")
    os.chmod(legacy, 0o755)
    legacy_bytes = legacy.read_bytes()

    proc, status = _run(h, "r1")
    assert status not in (0, None), (
        "a failed activation must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert not legacy.is_symlink(), (
        "the legacy executable must NOT have been replaced by a link")
    assert legacy.exists(), "the legacy executable must still exist"
    assert legacy.read_bytes() == legacy_bytes, (
        "the legacy executable must be unchanged after a failed cutover")
    assert _current_target(h) is None, (
        "`current` must be restored to absent; got %r"
        % _current_target(h))


def test_a_failed_legacy_migration_preserves_the_legacy_backup(tmp_path):
    """The preserved legacy copy is rollback material and survives."""
    h = _harness(tmp_path, fail_mv="*/concurrencyd")
    _make_release(h["releases"], "r1")
    legacy = h["bin"]
    legacy.write_text("#!/bin/sh\n# legacy\n", encoding="utf-8")
    os.chmod(legacy, 0o755)

    proc, status = _run(h, "r1")
    assert status not in (0, None)
    backups = list(h["releases"].glob("legacy-concurrencyd.*"))
    assert backups, (
        "the preserved legacy executable must still be available for a "
        "rollback after a failed cutover")
    assert backups[0].read_bytes() == legacy.read_bytes(), (
        "the preserved copy must match the legacy executable")


# ---- recovery from a failure after the first path changed ---------------

def test_a_failure_after_the_first_path_changed_is_recovered(tmp_path):
    """A two-path cutover that fails on the second path is recovered.

    The first path (`current`) already changed when the failure
    happened. The recorded prior state must be restored, so the
    deployment is not left half-activated.
    """
    h = _harness(tmp_path, fail_mv="*/concurrencyd")
    _make_release(h["releases"], "r1")
    _make_release(h["releases"], "r2")
    # A prior MANAGED `current` with an ABSENT binary link: the two
    # paths differ, so the cutover has two steps.
    os.symlink("releases/r1", str(h["current"]))

    proc, status = _run(h, "r2")
    assert status not in (0, None), (
        "a failed activation must not report success:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert _current_target(h) == "releases/r1", (
        "the prior release must be restored after the failed cutover; "
        "got %r" % _current_target(h))
    assert not h["bin"].exists(), (
        "the binary link must be restored to absent")


# ---- the status must be accurate ----------------------------------------

def test_a_failed_activation_reports_a_nonzero_status(tmp_path):
    """A failed activation reports a NONZERO status, not success."""
    h = _harness(tmp_path, fail_mv="*/current")
    _make_release(h["releases"], "r1")
    proc, status = _run(h, "r1")
    assert status is not None, (
        "the activation status must be reported:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert status != 0, "a failed activation must not report status 0"


def test_an_unrecoverable_activation_reports_a_distinct_partial_status(
        tmp_path):
    """A failure whose restoration ALSO fails is reported distinctly.

    The operator must be able to tell "nothing changed" from "the
    deployment is half-activated and needs repair", and the affected
    paths must be named.
    """
    # The FIRST path changes (`current` switches to the new release),
    # then the SECOND path fails, and the RESTORATION of the first path
    # also fails. That is the unrecoverable case: the deployment is
    # left half-activated and must be reported as such.
    #
    # The restoration's `ln` is what fails, so it is targeted
    # specifically: the activation's own `ln` calls are untouched.
    h = _harness(tmp_path, fail_mv="*/concurrencyd",
                 fail_ln="*/.current.restore.*")
    _make_release(h["releases"], "r1")
    _make_release(h["releases"], "r2")
    os.symlink("releases/r1", str(h["current"]))

    proc, status = _run(h, "r2")
    assert status is not None, (
        "the activation status must be reported:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert status != 0, "an unrecoverable activation must not report 0"
    combined = proc.stdout + proc.stderr
    assert "PARTIAL" in combined.upper(), (
        "an unrecoverable activation must be reported as PARTIAL:\n%s"
        % combined)
    assert str(h["current"]) in combined, (
        "the affected path must be named:\n%s" % combined)
    assert str(h["bin"]) in combined, (
        "the affected path must be named:\n%s" % combined)


# ---- the negative control -----------------------------------------------

def test_the_original_unchecked_rename_reports_a_false_success(tmp_path):
    """The negative control: the ORIGINAL code reported a false success.

    The original activation renamed with an unchecked ``mv`` and ended
    by returning success. This is an ISOLATED COPY of that function --
    the shipped code is not modified -- and the same injected failure
    that the shipped code now refuses is shown to have produced a
    SUCCESS under the original.
    """
    original = textwrap.dedent("""\
        activate_release() {
            _id="$1"
            if [ -e "$BIN" ] || [ -L "$BIN" ]; then
                if [ -L "$BIN" ] && [ "$(readlink "$BIN")" = "$CURRENT/bin/concurrencyd" ]; then
                    :
                elif [ -L "$BIN" ]; then
                    return 1
                else
                    _legacy="$RELEASES/legacy-concurrencyd.$$"
                    cp -p "$BIN" "$_legacy" 2>/dev/null || return 1
                    chmod 0755 "$_legacy"
                    LEGACY_BACKUP="$_legacy"
                fi
            fi
            # THE ORIGINAL: an unchecked `mv`, and an explicit success.
            ln -s "releases/$_id" "$PREFIX/.current.$$"
            mv -T "$PREFIX/.current.$$" "$CURRENT"
            if [ ! -L "$BIN" ] || [ "$(readlink "$BIN")" != "$CURRENT/bin/concurrencyd" ]; then
                ln -s "$CURRENT/bin/concurrencyd" "$BIN.new.$$"
                mv -T "$BIN.new.$$" "$BIN"
            fi
            return 0
        }
        """)

    work = tmp_path / "original"
    prefix = work / "prefix"
    releases = prefix / "releases"
    bindir = work / "bin"
    shims = work / "shims"
    releases.mkdir(parents=True)
    bindir.mkdir(parents=True)
    shims.mkdir(parents=True)

    target = releases / "r1"
    (target / "bin").mkdir(parents=True)
    exe = target / "bin" / "concurrencyd"
    exe.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(exe, 0o755)

    _shim(str(shims), "mv", "LOCUS_FAIL_MV")

    script = work / "original.sh"
    with open(script, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent("""\
            #!/bin/sh
            set -eu
            PREFIX=%(prefix)s
            RELEASES=%(releases)s
            CURRENT=$PREFIX/current
            BIN=%(bin)s
            LEGACY_BACKUP=""
            %(code)s
            _st=0
            activate_release "$1" || _st=$?
            echo "ACTIVATION_STATUS=$_st"
            """) % {"prefix": prefix, "releases": releases,
                    "bin": bindir / "concurrencyd",
                    "code": original})
    os.chmod(script, 0o755)

    env = dict(os.environ)
    env["PATH"] = str(shims) + os.pathsep + env.get("PATH", "")
    env["LOCUS_FAIL_MV"] = "*/current"

    proc = subprocess.run(["sh", str(script), "r1"], capture_output=True,
                          text=True, check=False, env=env)
    status = None
    for line in proc.stdout.splitlines():
        if line.startswith("ACTIVATION_STATUS="):
            status = int(line.split("=", 1)[1])

    assert status == 0, (
        "the negative control must reproduce the ORIGINAL false success")
    # And the false success left the deployment BROKEN, which is exactly
    # what the shipped regression now refuses.
    current = prefix / "current"
    assert not current.exists(), (
        "the original left `current` absent after reporting success")
    binary = bindir / "concurrencyd"
    assert binary.is_symlink(), (
        "the original left a binary link behind")
    assert not binary.exists(), (
        "the original left a DANGLING binary link behind -- the exact "
        "failure the shipped code now prevents")
