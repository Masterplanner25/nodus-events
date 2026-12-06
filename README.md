# nodus-events

**Distributed event bus with Redis pub/sub, source-instance deduplication,
and pre-rehydration buffering.**

An `EventBus` broadcasts events over Redis pub/sub and, if you give it an
`AuditStore`, records every event it publishes there. No required external
dependencies: Redis needs the `[redis]` extra and a reachable server, and with
`enabled=False` the bus only records locally.

> **Status:** v0.2.0 — published on [PyPI](https://pypi.org/project/nodus-events/).

---

## Install

```bash
pip install nodus-events

# With Redis pub/sub support:
pip install "nodus-events[redis]"
```

---

## What it provides

| Component | Purpose |
|---|---|
| `EventBus` | Publish events via Redis pub/sub; record them in an optional audit store |
| `EventBusConfig` | Redis URL, channel, enabled flag, instance ID, buffer and reconnect settings |
| `Event` | Event record with type, payload, correlation ID, timestamp |
| `AuditStore` / `InMemoryAuditStore` | Event log (protocol + in-memory impl), opt-in per bus |
| `get_event_bus()` / `reset_event_bus()` | Process-level singleton |
| `publish_event()` | One-line emission through the singleton |

---

## Quick start (local only)

```python
from nodus_events import EventBus, EventBusConfig, InMemoryAuditStore

store = InMemoryAuditStore()
bus = EventBus(EventBusConfig(enabled=False), audit_store=store)

bus.publish("user.created", payload={"user_id": "u123"}, correlation_id="req-abc")
bus.publish("flow.completed", payload={"flow_id": "f1"})

for event in store.list():
    print(event.event_type, event.correlation_id, event.payload)
```

Output:

```
user.created req-abc {'user_id': 'u123'}
flow.completed None {'flow_id': 'f1'}
```

`publish()` never raises. It returns `True` only when the event reached Redis;
with `enabled=False` it records the event in the audit store and returns
`False`.

**There is no audit store unless you pass `audit_store=`.** Neither `EventBus`
nor `get_event_bus()` creates one, and the bus has no public attribute for it,
so keep your own reference.

### Redis is on by default

`EventBusConfig()` reads the environment:

| Field | Environment variable | Default |
|---|---|---|
| `redis_url` | `REDIS_URL` | `redis://localhost:6379/0` |
| `channel` | `NODUS_EVENT_BUS_CHANNEL` | `nodus:events` |
| `enabled` | `NODUS_EVENT_BUS_ENABLED` (`0`, `false`, `no`, `off` disable) | `True` |
| `instance_id` | `INSTANCE_ID` | `host:pid:random`, one per process |

So a bus built without a config tries to reach Redis on every publish. When
Redis is unreachable, or the `redis` package is not installed, each publish
logs a warning and returns `False`, and a connection attempt can take a couple
of seconds.

**After 3 consecutive failures, publishing pauses and then retries:**
- **During the pause,** `publish()` returns `False` at once without trying Redis,
  so callers don't wait on a dead connection. The event is still recorded in the
  audit store.
- **When the pause ends,** the next publish tries once. A success ends the pause;
  a failure starts a new pause twice as long.
- **The pause** starts at `reconnect_base_delay` (1 s) and is capped at
  `reconnect_max_delay` (30 s), the same backoff the subscriber uses to
  reconnect.
- **The subscriber** is not affected and reconnects on its own.

Through 0.1.0, 3 failures disabled the bus for the rest of the process, and it
never recovered when Redis came back (#5). To run without Redis, pass
`enabled=False` or set `NODUS_EVENT_BUS_ENABLED=false`.

---

## One-line emission

```python
from nodus_events import EventBusConfig, get_event_bus, publish_event

bus = get_event_bus(EventBusConfig(enabled=False), audit_store=store)
publish_event("user.created", payload={"user_id": "u456"})
print(len(store))
```

Output (the two events from the quick start, plus this one):

```
3
```

`publish_event` publishes through `get_event_bus()`, so configure the singleton
with its first call.

---

## Redis pub/sub

```python
from nodus_events import EventBus, EventBusConfig

def on_event(event_type, correlation_id):
    print("received", event_type, correlation_id)
    return 1  # number of listeners notified; the bus ignores it

config = EventBusConfig(
    redis_url="redis://localhost:6379/0",
    channel="nodus:events",
    instance_id="worker-1",   # dedup: skips events published under this ID
)

bus = EventBus(config)
bus.mark_rehydrated()          # deliver immediately; see buffering below
bus.start_subscriber(on_event)
```

The subscriber runs on a background daemon thread and calls `on_event` with
`(event_type, correlation_id)`. To receive the published payload too, opt in:

```python
def on_event_with_data(event_type, correlation_id, payload):
    print("received", event_type, correlation_id, payload)   # payload is a dict, {} if none
    return 1

bus.start_subscriber(on_event_with_data, with_payload=True)
```

`with_payload` is off by default, so two-argument callbacks keep working.
Through 0.1.0 the payload was published but never delivered: a receiving
instance learned which event happened, not its data (#6). On
a lost connection the thread reconnects with exponential backoff, from
`reconnect_base_delay` up to `reconnect_max_delay`. `start_subscriber` does
nothing on a disabled bus or when a subscriber is already running.

Messages whose `source_instance_id` equals this bus's `instance_id` are
skipped, which prevents echo loops.
- **The default `instance_id` is per process**, `host:pid:random`, so two
  processes on one host receive each other's events. Every default bus in one
  process shares the id, so they skip each other's events too. A forked child
  gets its own.
- **To make processes act as one instance**, give them the same `INSTANCE_ID`;
  they then skip each other's events.
- **`HOSTNAME` is no longer used.** In Kubernetes it names the pod, which all of
  its worker processes share.

Through 0.1.0 the default was `HOSTNAME` or the host name, so two processes on
one machine silently dropped each other's events (#4).

```python
print(bus.get_status())
bus.stop(timeout=1.0)
```

`get_status()` returns:
- `enabled`: the configuration switch, which failures never change;
- `publish_paused`, and `publish_retry_in` (seconds until the next attempt, or
  `None`);
- `subscriber_running`;
- `redis_connected` (it pings Redis);
- `buffered_events`.

`stop(timeout=None)` sets a stop flag and joins the subscriber thread, which
closes its Redis subscription on the way out:
- **Once subscribed,** the thread checks the flag every 0.2 s, so `stop()`
  returns promptly whether or not messages arrive.
- **During a reconnect backoff,** it returns at once.
- **During a connection attempt,** it waits for that attempt, at most 1 s, the
  subscriber's connect timeout.

`stop_subscriber()` sets the flag without waiting. Through 0.1.0 the thread
noticed the flag only when a message arrived: `stop()` without a timeout could
block until another instance published, and with one it returned with the
thread still running (#3).

---

## Pre-rehydration buffering

Until `mark_rehydrated()` is called, events that arrive over Redis are not
delivered to the subscriber callback. They are held in memory instead, up to
`max_buffer_size`, and events past that limit are dropped. After startup
re-registration is done:

```python
bus.mark_rehydrated()
drained = bus.drain_buffered_events(on_event)   # returns how many were dispatched
```

`drain_buffered_events(notify_fn)` passes each buffered event to `notify_fn`
in arrival order. Events that arrive after `mark_rehydrated()` go straight to
the subscriber callback. The buffer keeps each event's payload. Drain with the
same `with_payload=` you gave `start_subscriber()`, and a buffered event reaches
the callback exactly as a live one would.

---

## EventBusConfig

```python
from nodus_events import EventBusConfig

config = EventBusConfig(
    redis_url="redis://localhost:6379/0",
    channel="nodus:events",
    enabled=True,
    instance_id="worker-1",       # optional; the default is per process
    max_buffer_size=1000,         # pre-rehydration buffer cap
    reconnect_base_delay=1.0,     # subscriber reconnect backoff, seconds...
    reconnect_max_delay=30.0,     # ...doubling up to this cap
)
```

The values shown for the last three fields are their defaults; the first four
default to the environment (table above). `redis_url` cannot be `None`; to run
without Redis, set `enabled=False`.

---

## Event record

```python
from nodus_events import Event

event = Event("user.created", payload={"user_id": "u123"})

event.event_type          # str
event.correlation_id      # str | None
event.source_instance_id  # str; "" unless set (the bus sets its instance_id)
event.payload             # dict; {} when none is given
event.timestamp           # datetime, timezone-aware UTC
```

---

## AuditStore protocol

```python
from nodus_events import AuditStore, InMemoryAuditStore

store = InMemoryAuditStore()             # keeps the newest 10,000 (max_size=)
store.record(event)
events = store.list()                    # the 100 most recent
events = store.list(event_type="user.created")
events = store.list(limit=50)
assert isinstance(store, AuditStore)     # a runtime-checkable Protocol
```

Implement `record(event)` and `list(event_type=None, limit=100)` to back the
log with a database. An exception from `record` is swallowed by `publish`.

---

## Singleton management

```python
from nodus_events import EventBusConfig, get_event_bus, reset_event_bus

reset_event_bus()
bus = get_event_bus(EventBusConfig(enabled=False))    # creates the singleton
bus2 = get_event_bus(EventBusConfig(channel="other")) # same instance; config ignored
assert bus is bus2

# In tests — reset between cases:
reset_event_bus()
```

---

## Compatibility

Three things depend on this package not changing under them.

**nodus-sdk's imports.** It takes `EventBus`, `EventBusConfig` and
`get_event_bus` from the package root, builds `EventBusConfig(redis_url=...,
channel=...)`, and passes the config as the first positional argument of
`EventBus(...)` and `get_event_bus(...)`. CI's `dependents` job runs nodus-sdk's
nodus-events tests against every change here.

**The message on the Redis channel.** It's a JSON object with `event_type`,
`correlation_id`, `source_instance_id` and `payload`. Processes on different
releases can share one channel during a rolling upgrade, so an older receiver
must still understand what a newer sender publishes, and the reverse.

**Your code.** It uses the `Event` record (`event_type`, `correlation_id`,
`source_instance_id`, `payload`, `timestamp`), the `AuditStore` protocol
(`record`, `list`), and the callback passed to `start_subscriber` /
`drain_buffered_events`.

**What counts as breaking:**

| Change | Effect on existing code | Kind |
|---|---|---|
| A root export (`EventBus`, `EventBusConfig`, `get_event_bus`, ...) removed or renamed, or `EventBusConfig`'s `redis_url` / `channel` changed | nodus-sdk breaks | Breaking |
| A key removed or renamed in the Redis message, or a new key a receiver *requires* | Instances on different releases drop or misread each other's events | Breaking |
| `Event` / `AuditStore` fields or methods removed or renamed, or the subscriber callback's arguments changed | Custom stores and callbacks break | Breaking |
| When an event is delivered, deduplicated, buffered or dropped | Subscribers see different events | Breaking (behaviour) |
| New optional key in the message (receivers ignore unknown keys), config field with a default, or method | None | Compatible |

Before 1.0, a compatible change takes a patch release and a breaking change a
minor release (0.x → 0.x+1). A breaking change's CHANGELOG entry opens by saying
what breaks.

---

## Design

- **No required dependencies.** Redis is opt-in via the `[redis]` extra, but
  `enabled` defaults to `True`; see [Redis is on by default](#redis-is-on-by-default).
- **Source-instance dedup.** A bus skips messages published under its own
  `instance_id`.
- **Pre-rehydration buffer.** Events arriving before `mark_rehydrated()` are
  buffered (up to `max_buffer_size`) and replayed by `drain_buffered_events()`.
- **Non-fatal.** `publish` never raises; a failing subscriber callback is
  logged and skipped.
- **Thread-safe.** Singleton creation, publishing, the audit store and the
  buffer use `threading.Lock`.

---

## Development

```bash
pip install -e ".[dev]"
pytest tests/ -q
```

---

## License

MIT — see [LICENSE](LICENSE).
