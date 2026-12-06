"""#6: a subscriber can receive the payload that was published.

The end-to-end test runs a real subscriber thread over fakeredis; the others
drive `_handle_message` directly, as test_events.py does."""
import json
import threading
import time

import pytest

fakeredis = pytest.importorskip("fakeredis", reason="fakeredis not installed")
import redis  # noqa: E402

from nodus_events import EventBus, EventBusConfig  # noqa: E402


def _msg(event_type="order.created", correlation_id="c1", payload=None, source="other"):
    return json.dumps({
        "event_type": event_type, "correlation_id": correlation_id,
        "source_instance_id": source, "payload": payload if payload is not None else {},
    })


def _bus(rehydrated=True):
    bus = EventBus(EventBusConfig(enabled=False, instance_id="me"))
    if rehydrated:
        bus.mark_rehydrated()
    return bus


def test_with_payload_the_callback_receives_it():
    got = []
    _bus()._handle_message(_msg(payload={"order_id": 42}),
                           lambda *a: got.append(a) or 1, True)
    # Through 0.1.0 there was no way to receive it.
    assert got == [("order.created", "c1", {"order_id": 42})]


def test_without_with_payload_the_callback_still_gets_two_arguments():
    got = []
    _bus()._handle_message(_msg(payload={"order_id": 42}),
                           lambda event_type, correlation_id: got.append((event_type, correlation_id)) or 1)
    assert got == [("order.created", "c1")]


@pytest.mark.parametrize("wire_payload", [None, [1, 2], "text", 7])
def test_a_missing_or_non_dict_payload_arrives_as_an_empty_dict(wire_payload):
    got = []
    message = json.loads(_msg())
    if wire_payload is None:
        del message["payload"]
    else:
        message["payload"] = wire_payload
    _bus()._handle_message(json.dumps(message), lambda *a: got.append(a) or 1, True)
    assert got == [("order.created", "c1", {})]


def test_a_buffered_event_keeps_its_payload_until_drained():
    bus = _bus(rehydrated=False)
    bus._handle_message(_msg(payload={"order_id": 42}), lambda *a: 1, True)
    bus.mark_rehydrated()
    with_payload, without = [], []
    assert bus.drain_buffered_events(lambda *a: with_payload.append(a) or 1, with_payload=True) == 1
    assert with_payload == [("order.created", "c1", {"order_id": 42})]
    # The two-argument drain still works on what is buffered.
    bus._rehydrated = False
    bus._handle_message(_msg(payload={"order_id": 43}), lambda *a: 1)
    bus.mark_rehydrated()
    assert bus.drain_buffered_events(lambda *a: without.append(a) or 1) == 1
    assert without == [("order.created", "c1")]


@pytest.mark.parametrize("data", ["[1]", "5", '"x"', "null"])
def test_a_message_that_is_not_an_object_is_ignored(data):
    got = []
    _bus()._handle_message(data, lambda *a: got.append(a) or 1, True)
    assert got == []


def test_end_to_end_over_redis_the_payload_reaches_another_instance(monkeypatch):
    server = fakeredis.FakeServer()
    monkeypatch.setattr(redis, "from_url",
                        lambda url, **kw: fakeredis.FakeRedis(server=server, decode_responses=True))
    got, arrived = [], threading.Event()

    def notify(*args):
        got.append(args)
        arrived.set()
        return 1

    receiver = EventBus(EventBusConfig(enabled=True, instance_id="R"))
    receiver.mark_rehydrated()
    receiver.start_subscriber(notify, with_payload=True)
    try:
        deadline = time.monotonic() + 5
        sender = EventBus(EventBusConfig(enabled=True, instance_id="S"))
        while not arrived.is_set() and time.monotonic() < deadline:
            sender.publish("order.created", correlation_id="c1", payload={"order_id": 42})
            arrived.wait(0.2)
        assert got and got[0] == ("order.created", "c1", {"order_id": 42})
    finally:
        receiver.stop_subscriber()
