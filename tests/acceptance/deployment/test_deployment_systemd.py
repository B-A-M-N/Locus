"""Scope-bound systemd mutation adapter contract tests."""

from types import SimpleNamespace
import os

import pytest

from gateway.deployment.systemd import (
    ExecStartIdentity,
    SystemdManagerContext,
    SystemdPreconditionError,
    SystemdUnitController,
)


UNIT = "fi-gateway.service"
ARGV = ("/srv/locus/releases/candidate/venv/bin/python", "ops/launch_locus.py")
PREVIOUS_ARGV = ("/srv/locus/releases/previous/venv/bin/python",
                 "ops/launch_locus.py")
EXEC_IDENTITY = ExecStartIdentity(path=ARGV[0], argv=ARGV)
EXEC_BEFORE = (
    " { path=/srv/locus/releases/candidate/venv/bin/python ; "
    "argv[]=/srv/locus/releases/candidate/venv/bin/python ops/launch_locus.py ; "
    "ignore_errors=no ; start_time=[Mon 2026-11-02 10:00:00 UTC] ; "
    "stop_time=[n/a] ; pid=101 ; code=(null) ; status=0/0 }"
)
EXEC_AFTER = (
    " { path=/srv/locus/releases/candidate/venv/bin/python ; "
    "argv[]=/srv/locus/releases/candidate/venv/bin/python ops/launch_locus.py ; "
    "ignore_errors=no ; start_time=[Mon 2026-11-02 10:01:00 UTC] ; "
    "stop_time=[n/a] ; pid=202 ; code=(null) ; status=0/0 }"
)


def _show(*, pid, active="active", reload="no", exec_start=EXEC_BEFORE):
    return SimpleNamespace(stdout=(
        f"ActiveState={active}\nMainPID={pid}\n"
        f"NeedDaemonReload={reload}\nExecStart={exec_start}\n"))


class Runner:
    def __init__(self, shows, *, restart_error=None, daemon_reload_error=None):
        self.shows = list(shows)
        self.restart_error = restart_error
        self.daemon_reload_error = daemon_reload_error
        self.calls = []

    def __call__(self, command, **kwargs):
        self.calls.append((list(command), kwargs))
        if "show" in command:
            return self.shows.pop(0)
        if "restart" in command and self.restart_error:
            raise self.restart_error
        if "daemon-reload" in command and self.daemon_reload_error:
            raise self.daemon_reload_error
        return SimpleNamespace(stdout="")


def _controller(runner, *, process_reader=None):
    return SystemdUnitController(
        run=runner,
        process_reader=process_reader or (
            lambda pid: {"pid": pid, "argv": PREVIOUS_ARGV
                         if pid == 101 else ARGV}),
    )


def test_manager_context_rejects_scope_uid_mismatch(monkeypatch):
    with pytest.raises(ValueError, match="system manager.*UID 0"):
        SystemdManagerContext(scope="system", uid=1000)

    caller_uid = os.geteuid()
    requested_uid = caller_uid + 1
    runner = Runner([_show(pid=101)])
    controller = _controller(runner)
    context = SystemdManagerContext(scope="user", uid=requested_uid)
    monkeypatch.setattr("gateway.deployment.systemd.os.geteuid", lambda: caller_uid)

    with pytest.raises(PermissionError, match="does not own"):
        controller.read_unit(context, UNIT)
    assert runner.calls == []


def test_user_manager_command_is_explicit_and_never_uses_sudo(monkeypatch):
    uid = os.geteuid()
    monkeypatch.setattr("gateway.deployment.systemd.os.geteuid", lambda: uid)
    runner = Runner([_show(pid=101)])
    controller = _controller(runner)

    controller.read_unit(SystemdManagerContext("user", uid), UNIT)

    command = runner.calls[0][0]
    assert command[:2] == ["systemctl", "--user"]
    assert "--no-ask-password" in command
    assert "sudo" not in command


def test_system_manager_command_is_explicit_and_never_uses_sudo():
    runner = Runner([_show(pid=101)])
    _controller(runner).read_unit(SystemdManagerContext("system", 0), UNIT)

    command = runner.calls[0][0]
    assert command[:2] == ["systemctl", "--system"]
    assert "--no-ask-password" in command
    assert "sudo" not in command


@pytest.mark.parametrize(("reload", "exec_start", "reason"), [
    ("yes", EXEC_BEFORE, "daemon-reload"),
    ("no", " { path=/old ; argv[]=/old ; ignore_errors=no }", "ExecStart"),
])
def test_stale_reload_or_wrong_execstart_prevents_restart(
        reload, exec_start, reason):
    runner = Runner([_show(pid=101, reload=reload, exec_start=exec_start)])
    controller = _controller(runner)
    context = SystemdManagerContext("system", 0)

    with pytest.raises(SystemdPreconditionError, match=reason):
        controller.restart_and_verify(
            context, UNIT, expected_exec_start=EXEC_IDENTITY,
            expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV,
            expected_argv=ARGV)

    assert all("restart" not in call[0] for call in runner.calls)


def test_restart_command_failure_returns_unverified_evidence():
    runner = Runner([_show(pid=101)], restart_error=RuntimeError("systemctl failed"))
    controller = _controller(runner)
    result = controller.restart_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV,
        expected_argv=ARGV)

    assert result.verified is False
    assert result.reason_code == "restart_command_failed"
    assert result.previous_pid == 101
    assert result.main_pid is None
    assert [call[0][0] for call in runner.calls] == ["systemctl", "systemctl"]


def test_restart_verifies_fresh_pid_and_process_command():
    runner = Runner([_show(pid=101), _show(pid=202, exec_start=EXEC_AFTER)])
    process_reads = []

    def read_process(pid):
        process_reads.append(pid)
        return {"pid": pid, "argv": list(PREVIOUS_ARGV if pid == 101 else ARGV)}

    controller = _controller(runner, process_reader=read_process)
    result = controller.restart_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV,
        expected_argv=ARGV)

    assert result.verified is True
    assert result.reason_code == "verified"
    assert result.previous_pid == 101
    assert result.main_pid == 202
    assert process_reads == [101, 202]
    assert [call[0][0] for call in runner.calls] == [
        "systemctl", "systemctl", "systemctl"]
    assert runner.calls[1][0][-2:] == ["restart", UNIT]


def test_restart_with_unreadable_or_wrong_fresh_process_stays_unverified():
    runner = Runner([_show(pid=101), _show(pid=202, exec_start=EXEC_AFTER)])
    controller = _controller(
        runner, process_reader=lambda pid: {
            "pid": pid,
            "argv": PREVIOUS_ARGV if pid == 101 else ["/wrong"]})

    result = controller.restart_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV,
        expected_argv=ARGV)

    assert result.verified is False
    assert result.reason_code == "post_restart_command_mismatch"


@pytest.mark.parametrize(("observed_pid", "observed_argv"), [
    (999, PREVIOUS_ARGV),
    (101, ("/srv/locus/releases/other/venv/bin/python", "ops/launch_locus.py")),
])
def test_restart_refuses_when_live_previous_process_disagrees_with_journal(
        observed_pid, observed_argv):
    runner = Runner([_show(pid=observed_pid)])
    controller = _controller(
        runner,
        process_reader=lambda pid: {"pid": pid, "argv": observed_argv},
    )

    with pytest.raises(SystemdPreconditionError, match="journaled"):
        controller.restart_and_verify(
            SystemdManagerContext("system", 0), UNIT,
            expected_exec_start=EXEC_IDENTITY,
            expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV,
            expected_argv=ARGV)

    assert all("restart" not in call[0] for call in runner.calls)


@pytest.mark.parametrize("exec_start", [
    "not-a-systemd-exec-object",
    "{ path=/candidate ; argv[]=/other ; ignore_errors=no }",
    "{ path=/candidate ; argv[]=/candidate ; unexpected=extra ; "
    "ignore_errors=no }",
])
def test_unreadable_or_ambiguous_execstart_fails_closed(exec_start):
    runner = Runner([_show(pid=101, exec_start=exec_start)])

    with pytest.raises(ValueError, match="ExecStart"):
        _controller(runner).read_unit(SystemdManagerContext("system", 0), UNIT)

    assert runner.calls
    assert all("restart" not in call[0] for call in runner.calls)


def test_execstart_parser_preserves_quoted_semicolon_argument():
    serialized = (
        "{ path=/candidate ; argv[]=/candidate 'value;with;semicolons' ; "
        "ignore_errors=no ; start_time=[now] ; pid=101 ; code=(null) ; status=0/0 }"
    )
    runner = Runner([_show(pid=101, exec_start=serialized)])

    observed = _controller(runner).read_unit(SystemdManagerContext("system", 0), UNIT)

    assert observed.effective_exec_start == ExecStartIdentity(
        path="/candidate", argv=("/candidate", "value;with;semicolons"))


def test_daemon_reload_verifies_candidate_loaded_without_restarting_process():
    runner = Runner([
        _show(pid=101),
        _show(pid=101, reload="no", exec_start=EXEC_AFTER),
    ])
    process_reads = []

    def read_process(pid):
        process_reads.append(pid)
        return {"pid": pid, "argv": PREVIOUS_ARGV}

    controller = _controller(runner, process_reader=read_process)
    result = controller.daemon_reload_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV)

    assert result.verified is True
    assert result.reason_code == "verified"
    assert result.main_pid == 101
    assert [call[0][0] for call in runner.calls] == [
        "systemctl", "systemctl", "systemctl"]
    assert runner.calls[1][0][-1] == "daemon-reload"
    assert all("restart" not in call[0] for call in runner.calls)
    assert process_reads == [101, 101]


@pytest.mark.parametrize(("after", "reason"), [
    (_show(pid=101, reload="yes", exec_start=EXEC_AFTER),
     "daemon_reload_still_required"),
    (_show(pid=101, reload="no", exec_start=" { path=/old ; argv[]=/old ; ignore_errors=no }"),
     "loaded_execstart_mismatch"),
    (_show(pid=999, reload="no", exec_start=EXEC_AFTER),
     "post_reload_process_changed"),
])
def test_daemon_reload_requires_fresh_candidate_and_unchanged_process(after, reason):
    runner = Runner([_show(pid=101), after])
    controller = _controller(runner)

    result = controller.daemon_reload_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV)

    assert result.verified is False
    assert result.reason_code == reason
    assert all("restart" not in call[0] for call in runner.calls)


def test_daemon_reload_command_failure_is_unverified():
    runner = Runner(
        [_show(pid=101)],
        daemon_reload_error=RuntimeError("reload failed"))
    controller = _controller(runner)

    result = controller.daemon_reload_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV)

    assert result.verified is False
    assert result.reason_code == "daemon_reload_command_failed"
    assert runner.calls[-1][0][-1] == "daemon-reload"


def test_daemon_reload_rejects_changed_process_argv():
    runner = Runner([
        _show(pid=101),
        _show(pid=101, reload="no", exec_start=EXEC_AFTER),
    ])
    reads = 0

    def read_process(pid):
        nonlocal reads
        reads += 1
        argv = PREVIOUS_ARGV if reads == 1 else (
            "/srv/locus/releases/other/venv/bin/python", "ops/launch_locus.py")
        return {"pid": pid, "argv": argv}

    result = _controller(runner, process_reader=read_process).daemon_reload_and_verify(
        SystemdManagerContext("system", 0), UNIT,
        expected_exec_start=EXEC_IDENTITY,
        expected_previous_pid=101, expected_previous_argv=PREVIOUS_ARGV)

    assert result.verified is False
    assert result.reason_code == "post_reload_process_changed"
    assert all("restart" not in call[0] for call in runner.calls)
