"""#5: after 3 failed publishes the bus pauses publishing and retries after a
backoff, instead of disabling itself for good."""
import pytest

from nodus_events import EventBus, EventBusConfig, InMemoryAuditStore


class _Client:
    """A Redis client stub the test makes fail or succeed."""

    def __init__(self):
        self.up = False
        self.attempts = 0

    def publish(self, channel, message):
        self.attempts += 1
        if not self.up:
            raise ConnectionError("redis down")
        return 1

    def ping(self):
        if not self.up:
            raise ConnectionError("redis down")
        return True


class _Bus(EventBus):
    """An EventBus with a stub client and a clock the test sets."""

    def __init__(self, client, **config):
        self.now = 1000.0
        super().__init__(EventBusConfig(enabled=True, instance_id="A",
                                        reconnect_base_delay=1.0, reconnect_max_delay=4.0, **config),
                         audit_store=InMemoryAuditStore())
        self._client = client

    def _get_pub_client(self):
        return self._client

    def _monotonic(self):
        return self.now


def _bus():
    client = _Client()
    return _Bus(client), client


def _fail_three_times(bus):
    for _ in range(3):
        assert bus.publish("e") is False


def test_after_three_failures_publishing_pauses_without_trying_redis():
    bus, client = _bus()
    _fail_three_times(bus)
    assert client.attempts == 3
    assert bus.publish("e") is False
    assert client.attempts == 3                    # paused: Redis wasn't tried
    status = bus.get_status()
    assert (status["enabled"], status["publish_paused"], status["publish_retry_in"]) == (True, True, 1.0)


def test_when_redis_comes_back_publishing_resumes_after_the_pause():
    bus, client = _bus()
    _fail_three_times(bus)
    client.up = True
    bus.now += 1.0                                  # the pause has passed
    # Through 0.1.0: False for the life of the process.
    assert bus.publish("e") is True
    status = bus.get_status()
    assert (status["publish_paused"], status["publish_retry_in"]) == (False, None)
    assert bus._consecutive_failures == 0


def test_a_failed_retry_doubles_the_pause_up_to_the_cap():
    bus, client = _bus()
    _fail_three_times(bus)                          # paused for 1 s
    pauses = []
    for _ in range(4):
        bus.now += 100                              # well past any pause
        before = client.attempts
        assert bus.publish("e") is False            # one retry, which fails
        assert client.attempts == before + 1
        pauses.append(bus.get_status()["publish_retry_in"])
    assert pauses == [2.0, 4.0, 4.0, 4.0]          # base 1 s doubling, capped at 4 s


def test_a_success_resets_the_backoff():
    bus, client = _bus()
    _fail_three_times(bus)
    bus.now += 100
    bus.publish("e")                                # failed retry: next pause 2 s
    client.up = True
    bus.now += 100
    assert bus.publish("e") is True
    client.up = False
    _fail_three_times(bus)
    assert bus.get_status()["publish_retry_in"] == 1.0   # back to the base delay


def test_events_are_still_recorded_locally_while_paused():
    bus, _ = _bus()
    _fail_three_times(bus)
    bus.publish("during.pause")
    assert [e.event_type for e in bus._audit.list()][-1] == "during.pause"


def test_the_enabled_switch_never_flips():
    bus, _ = _bus()
    _fail_three_times(bus)
    assert bus._enabled is True
    assert bus.get_status()["enabled"] is True


def test_a_bus_disabled_by_config_never_tries_and_is_not_paused():
    client = _Client()
    bus = _Bus(client)
    bus._enabled = False                            # as EventBusConfig(enabled=False)
    for _ in range(5):
        assert bus.publish("e") is False
    assert client.attempts == 0
    assert bus.get_status()["publish_paused"] is False


def test_start_subscriber_still_starts_after_publish_failures(monkeypatch):
    fakeredis = pytest.importorskip("fakeredis")
    import redis
    monkeypatch.setattr(redis, "from_url",
                        lambda url, **kw: fakeredis.FakeRedis(server=fakeredis.FakeServer(),
                                                              decode_responses=True))
    bus, _ = _bus()
    _fail_three_times(bus)
    # Through 0.1.0 start_subscriber() was a no-op once the bus had disabled itself.
    bus.start_subscriber(lambda *a: 1)
    try:
        assert bus.get_status()["subscriber_running"] is True
    finally:
        bus.stop_subscriber()
