"""#3: stop() ends the subscriber thread promptly, whether or not messages
arrive, and closes its connection.

Every stop here is bounded (a timeout, or a helper thread joined with one), so
a regression fails the test instead of hanging the suite."""
import threading
import time

import pytest

fakeredis = pytest.importorskip("fakeredis", reason="fakeredis not installed")
import redis  # noqa: E402

from nodus_events import EventBus, EventBusConfig  # noqa: E402

CHANNEL = "nodus:events"


@pytest.fixture
def server(monkeypatch):
    server = fakeredis.FakeServer()
    monkeypatch.setattr(redis, "from_url",
                        lambda url, **kw: fakeredis.FakeRedis(server=server, decode_responses=True))
    return server


def _subscribers(server):
    return fakeredis.FakeRedis(server=server).pubsub_numsub(CHANNEL)[0][1]


def _subscribed_bus(server):
    bus = EventBus(EventBusConfig(enabled=True, instance_id="A", channel=CHANNEL))
    bus.start_subscriber(lambda *a: 1)
    deadline = time.monotonic() + 10
    while _subscribers(server) < 1:
        assert time.monotonic() < deadline, "subscriber never subscribed"
        time.sleep(0.02)
    return bus


def test_stop_returns_promptly_on_a_quiet_channel(server):
    bus = _subscribed_bus(server)
    thread = bus._subscriber_thread
    t0 = time.monotonic()
    bus.stop(timeout=5)
    # Through 0.1.0: the full 5 s, with the thread still running.
    assert time.monotonic() - t0 < 1.5
    assert not thread.is_alive()


def test_stop_without_a_timeout_returns(server):
    bus = _subscribed_bus(server)
    stopper = threading.Thread(target=bus.stop, daemon=True)
    stopper.start()
    stopper.join(5)
    # Through 0.1.0 it blocked until another instance published.
    assert not stopper.is_alive()


def test_stop_closes_the_subscription(server):
    bus = _subscribed_bus(server)
    assert _subscribers(server) == 1
    bus.stop(timeout=5)
    assert _subscribers(server) == 0


def test_stop_subscriber_ends_the_thread_too(server):
    bus = _subscribed_bus(server)
    thread = bus._subscriber_thread
    bus.stop_subscriber()
    thread.join(5)
    assert not thread.is_alive()


def test_stop_interrupts_a_reconnect_backoff(monkeypatch):
    attempts = []

    def unreachable(url, **kw):
        attempts.append(kw)
        raise ConnectionError("redis down")

    monkeypatch.setattr(redis, "from_url", unreachable)
    bus = EventBus(EventBusConfig(enabled=True, instance_id="A",
                                  reconnect_base_delay=30.0, reconnect_max_delay=30.0))
    bus.start_subscriber(lambda *a: 1)
    deadline = time.monotonic() + 5
    while not attempts:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    time.sleep(0.1)                               # now in the 30 s backoff
    thread = bus._subscriber_thread
    t0 = time.monotonic()
    bus.stop(timeout=5)
    # Through 0.1.0 the backoff was time.sleep(30).
    assert time.monotonic() - t0 < 1.0
    assert not thread.is_alive()


def test_the_subscriber_connects_with_a_timeout(monkeypatch):
    seen = []

    def capture(url, **kw):
        seen.append(kw)
        raise ConnectionError("stop here")

    monkeypatch.setattr(redis, "from_url", capture)
    bus = EventBus(EventBusConfig(enabled=True, instance_id="A"))
    bus.start_subscriber(lambda *a: 1)
    deadline = time.monotonic() + 5
    while not seen:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    bus.stop(timeout=5)
    assert seen[0].get("socket_connect_timeout") == 1


def test_messages_still_arrive_while_running(server):
    got, arrived = [], threading.Event()
    receiver = EventBus(EventBusConfig(enabled=True, instance_id="R", channel=CHANNEL))
    receiver.mark_rehydrated()
    receiver.start_subscriber(lambda *a: got.append(a) or arrived.set() or 1)
    try:
        sender = EventBus(EventBusConfig(enabled=True, instance_id="S", channel=CHANNEL))
        deadline = time.monotonic() + 10
        while not arrived.is_set() and time.monotonic() < deadline:
            sender.publish("e", correlation_id="c1")
            arrived.wait(0.2)
        assert got and got[0] == ("e", "c1")
    finally:
        receiver.stop(timeout=5)
