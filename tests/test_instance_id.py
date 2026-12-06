"""#4: the default instance_id identifies the process, not the host, so two
processes on one machine don't drop each other's events."""
import json
import os
import socket
import subprocess
import sys

import pytest

import nodus_events.config as config_module
from nodus_events import EventBus, EventBusConfig

_CHILD = "from nodus_events import EventBusConfig; print(EventBusConfig().instance_id)"


@pytest.fixture
def no_env(monkeypatch):
    monkeypatch.delenv("INSTANCE_ID", raising=False)
    monkeypatch.delenv("HOSTNAME", raising=False)


def _child_ids(n=2, env=None):
    child_env = {k: v for k, v in os.environ.items() if k not in ("INSTANCE_ID", "HOSTNAME")}
    child_env.update(env or {})
    return [subprocess.run([sys.executable, "-c", _CHILD], capture_output=True, text=True,
                           env=child_env, timeout=60).stdout.strip() for _ in range(n)]


def test_two_processes_on_one_host_get_different_ids():
    a, b = _child_ids()
    # Through 0.1.0 both were the host name.
    assert a and b and a != b


def test_hostname_no_longer_makes_processes_share_an_id():
    # In Kubernetes HOSTNAME is the pod name, shared by its worker processes.
    a, b = _child_ids(env={"HOSTNAME": "pod-1"})
    assert a != b


def test_instance_id_is_still_the_explicit_override():
    a, b = _child_ids(env={"INSTANCE_ID": "shared"})
    assert a == b == "shared"


def test_every_default_bus_in_one_process_shares_the_id(no_env):
    assert EventBusConfig().instance_id == EventBusConfig().instance_id


def test_the_default_reads_host_pid_random(no_env):
    host, pid, rand = EventBusConfig().instance_id.rsplit(":", 2)
    assert host == (socket.gethostname() or "unknown")
    assert pid == str(os.getpid())
    assert len(rand) == 8 and int(rand, 16) >= 0


def test_a_forked_child_gets_its_own_id(no_env, monkeypatch):
    parent = EventBusConfig().instance_id
    child_pid = os.getpid() + 1                  # captured before getpid is replaced
    monkeypatch.setattr(config_module.os, "getpid", lambda: child_pid)
    child = EventBusConfig().instance_id
    assert child != parent
    assert child.split(":")[1] == str(child_pid)


def test_a_default_bus_receives_an_event_from_another_process(no_env):
    (other_process_id,) = _child_ids(n=1)
    got = []
    bus = EventBus(EventBusConfig(enabled=False))
    bus.mark_rehydrated()
    bus._handle_message(json.dumps({"event_type": "order.created", "correlation_id": "c1",
                                    "source_instance_id": other_process_id, "payload": {}}),
                        lambda *a: got.append(a) or 1)
    assert got == [("order.created", "c1")]


def test_a_bus_still_skips_its_own_events(no_env):
    got = []
    bus = EventBus(EventBusConfig(enabled=False))
    bus.mark_rehydrated()
    bus._handle_message(json.dumps({"event_type": "x", "source_instance_id": bus._config.instance_id}),
                        lambda *a: got.append(a) or 1)
    assert got == []
