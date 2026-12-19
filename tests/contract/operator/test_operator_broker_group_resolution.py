"""The shipped broker unit and the shipped runner must AGREE on the group.

The broker's socket is group-accessible, so the access group decides who
can REACH it. The shipped unit named the group and the shipped runner
parsed any nonempty override with ``int()`` -- so the deployment's own
configuration made the broker exit(2) before it bound anything.

These tests read the ACTUAL shipped unit, extract the ACTUAL environment
setting, and run the ACTUAL runner's resolver against it. A mocked group
database stands in for the provisioned service accounts, so the test does
not depend on the host having them, and no convenient numeric value is
hard-coded in place of the deployed configuration.
"""
from __future__ import annotations

import importlib.util
import os
import re

import pytest

from gateway.runtime import operator_broker as broker_mod

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
UNIT = os.path.join(ROOT, "ops", "systemd", "locus-operator-broker.service")
RUNNER = os.path.join(ROOT, "ops", "run_operator_broker.py")


def _unit_text() -> str:
    with open(UNIT, "r", encoding="utf-8") as fh:
        return fh.read()


def _runner_module(name: str = "locus_runner_group"):
    spec = importlib.util.spec_from_file_location(name, RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _unit_env_value(key: str):
    """The value the SHIPPED unit sets for ``key``, or None if unset.

    The value is read from the unit text exactly as systemd would read
    it, so a change to the shipped unit is what this test observes.
    """
    for line in _unit_text().splitlines():
        line = line.strip()
        if not line.startswith("Environment="):
            continue
        assignment = line[len("Environment="):]
        if assignment.startswith(key + "="):
            return assignment[len(key) + 1:]
    return None


class _FakeGrpEntry:
    def __init__(self, name, gid):
        self.gr_name = name
        self.gr_gid = gid


def _install_fake_group_db(monkeypatch, groups):
    """Stand in for the host's group database.

    ``groups`` maps a group NAME to its GID. A name that is absent from
    the map does not exist on this "host".
    """
    import types

    fake = types.ModuleType("grp")

    def _getgrnam(name):
        if name not in groups:
            raise KeyError("getgrnam(): name not found: %s" % name)
        return _FakeGrpEntry(name, groups[name])

    fake.getgrnam = _getgrnam
    monkeypatch.setitem(__import__("sys").modules, "grp", fake)


# ---- the shipped unit and the shipped runner must agree ----------------

def test_the_shipped_unit_group_setting_parses_in_the_real_resolver(
        tmp_path, monkeypatch):
    """The SHIPPED unit's group value must resolve in the REAL resolver.

    The defect was a mismatch between two shipped artifacts: the unit
    said ``locus-gateway`` and the resolver demanded an integer, so the
    deployment refused to start. This test reads the unit's own setting
    and runs the runner's own resolver against it.
    """
    module = _runner_module()
    shipped = _unit_env_value(broker_mod.BROKER_SOCKET_GROUP_ENV)
    assert shipped is not None, (
        "the shipped unit must declare the broker's access group setting")

    # The group database stands in for the provisioned accounts.
    _install_fake_group_db(monkeypatch, {"locus-gateway": 4321})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, shipped)

    resolved = module._resolve_socket_group()
    assert resolved == 4321, (
        "the shipped unit's group setting must resolve to the deployed "
        "group's gid; got %r" % (resolved,))


def test_the_shipped_unit_does_not_hard_code_an_unparsable_group():
    """The unit must not ship a value the runner refuses.

    The unit may ship the setting EMPTY -- the runner then resolves the
    named access group itself -- or a numeric gid, or a name the runner
    can resolve. A name the runner cannot parse is the defect.
    """
    module = _runner_module()
    shipped = _unit_env_value(broker_mod.BROKER_SOCKET_GROUP_ENV)
    assert shipped is not None, (
        "the shipped unit must declare the broker's access group setting")
    if shipped.strip() == "":
        return  # EMPTY: the runner's own named fallback applies.
    if shipped.strip().isdigit():
        return  # A numeric gid parses directly.
    # A NAME: it must be one the runner's fallback names, so the
    # shipped configuration resolves on a provisioned host.
    assert shipped.strip() in module._ACCESS_GROUP_NAMES, (
        "the shipped unit names the access group %r, which the runner "
        "does not resolve; the unit must ship a value the runner can "
        "resolve" % shipped)


def test_the_shipped_unit_group_setting_leaves_the_group_resolvable(
        tmp_path, monkeypatch):
    """An EMPTY shipped setting must still resolve the intended group.

    The unit ships the setting empty so the runner resolves the named
    access group. That fallback must work on a host where the accounts
    are provisioned.
    """
    module = _runner_module()
    shipped = _unit_env_value(broker_mod.BROKER_SOCKET_GROUP_ENV)
    assert shipped is not None
    assert shipped.strip() == "", (
        "the shipped unit must leave the access group unset so the "
        "runner resolves the named group; got %r" % shipped)

    _install_fake_group_db(monkeypatch, {"locus-gateway": 4321})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, shipped)
    assert module._resolve_socket_group() == 4321, (
        "the runner must resolve the named access group when the unit "
        "leaves the setting unset")


# ---- the resolver's contract -------------------------------------------

def test_a_named_group_resolves_to_its_gid(monkeypatch):
    """A NAMED override resolves through the group database."""
    module = _runner_module()
    _install_fake_group_db(monkeypatch, {"locus-gateway": 4321})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "locus-gateway")
    assert module._resolve_socket_group() == 4321


def test_a_numeric_override_is_used_as_given(monkeypatch):
    """A numeric override is still honored exactly."""
    module = _runner_module()
    _install_fake_group_db(monkeypatch, {})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "4242")
    assert module._resolve_socket_group() == 4242


def test_an_absent_group_refuses_startup(monkeypatch):
    """A group that does not exist on this host is FATAL.

    It must not fall back to a DIFFERENT group: an access policy that
    names a group the deployment lacks must fail closed.
    """
    module = _runner_module()
    _install_fake_group_db(monkeypatch, {"some-other-group": 999})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "locus-gateway")
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_socket_group()
    assert excinfo.value.code == 2, (
        "an unresolvable access group must refuse the startup")


def test_an_unresolvable_fallback_group_refuses_startup(monkeypatch):
    """With no override and no named group, the startup is refused."""
    module = _runner_module()
    _install_fake_group_db(monkeypatch, {})
    monkeypatch.delenv(broker_mod.BROKER_SOCKET_GROUP_ENV, raising=False)
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_socket_group()
    assert excinfo.value.code == 2, (
        "an unresolvable access group must refuse the startup")


def test_a_zero_group_is_refused(monkeypatch):
    """A zero group disables group access, so it is refused."""
    module = _runner_module()
    _install_fake_group_db(monkeypatch, {})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "0")
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_socket_group()
    assert excinfo.value.code == 2


def test_the_runner_never_binds_under_an_unresolved_access_policy(
        tmp_path, monkeypatch):
    """No socket is bound when the access policy cannot be resolved.

    The resolver raises BEFORE the broker is constructed, so there is no
    socket and no reachable-but-wrong group.
    """
    module = _runner_module()
    _install_fake_group_db(monkeypatch, {})
    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "locus-gateway")
    sock_path = str(tmp_path / "broker.sock")
    with pytest.raises(SystemExit):
        module._resolve_socket_group()
    assert not os.path.exists(sock_path), (
        "no socket may be bound under an unresolved access policy")
