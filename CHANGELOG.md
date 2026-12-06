# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning: [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

---

## [0.2.0] — 2026-12-06

**Events that were dropped are now delivered.** The default `instance_id` is per
process (#4), so processes sharing a host or a pod, which used to skip each
other's events, now receive them. A bus whose publishes failed recovers when Redis
does (#5), where it used to stay off. A setup that relied on `HOSTNAME` to make
processes skip each other must set `INSTANCE_ID` instead. Under the README's
Compatibility rules a change to which events are delivered makes this a minor
release. The API is unchanged except for additions (`with_payload`, two
`get_status()` keys).

### Changed

- **#4: the default `instance_id` is per process, not per host.** It was
  `INSTANCE_ID`, else `HOSTNAME`, else the host name. Two processes on one machine,
  or worker processes in one Kubernetes pod, shared it, and each silently dropped
  the other's events while `publish()` returned `True`.
  - **New default.** `INSTANCE_ID` if set, else `host:pid:random`, made once per
    process and again after a `fork()`.
  - **`HOSTNAME`** is no longer read, since it names the pod, not the process.
  - **`INSTANCE_ID`** stays the explicit way to make processes one instance.
- **#5: three failed publishes no longer disable the bus for good.** `publish()`
  set the bus's `enabled` flag to `False` after 3 consecutive failures, and nothing
  ever set it back. So a Redis restart or a brief network blip turned cross-instance
  events off for the life of the process, `start_subscriber()` became a no-op, and
  `get_status()` reported `redis_connected: False` without checking.
  - **Pause, then retry.** After 3 failures publishing now *pauses*: `publish()`
    returns `False` at once without trying Redis. Once the pause ends, the next
    publish tries again; a success ends the pause, and a failure doubles it.
  - **Backoff.** The pause uses the subscriber's backoff settings
    (`reconnect_base_delay` 1 s, up to `reconnect_max_delay` 30 s) and the
    monotonic clock.
  - **`enabled`** stays the configuration switch and never changes at runtime.
  - **`get_status()`** gains `publish_paused` and `publish_retry_in`.

### Added

- **The published payload reaches subscribers (#6).** `publish()` put `payload` on
  the wire, but the receiving side passed only `(event_type, correlation_id)` to the
  callback, and the pre-rehydration buffer kept only that pair, so no other instance
  could read it. `start_subscriber(notify_fn, with_payload=True)` and
  `drain_buffered_events(notify_fn, with_payload=True)` now call
  `notify_fn(event_type, correlation_id, payload)`. The payload is a dict, `{}` when
  the message has none or a non-dict one. Both paths go through one helper, and the
  buffer now keeps the payload, so a drained event matches a live one. The default
  is unchanged: two-argument callbacks keep working.
- **`py.typed`.** The package already had type hints, but without this marker mypy
  and other type checkers ignored them in an installed copy.
- **PyPI metadata.** Adds classifiers (Python 3.11–3.13, `Typing :: Typed`), keywords,
  and Changelog and Issues links. `license` is now the SPDX expression `"MIT"` rather
  than the deprecated `{ text = ... }` table.
- **README: "Compatibility".** Lists what nodus-sdk imports, the JSON message
  instances share over Redis, and which changes break either.

### Fixed

- **#3: `stop()` blocked until the next message arrived, and the thread outlived
  `stop(timeout=...)`.** The subscriber sat in `pubsub.listen()`, which blocks until
  a message arrives, and checked the stop flag only then. So `stop()` without a
  timeout waited for another instance to publish, and `stop(timeout=N)` returned
  after the full N seconds with the thread still running and its subscription open.
  Now:
  - **Polling.** The subscriber polls with `get_message(timeout=0.2)`, checks the
    flag on every poll, and closes the pubsub connection in a `finally`.
  - **Backoff.** The reconnect wait is `Event.wait()`, not `time.sleep()`, so a
    stop interrupts it (it could be 30 s).
  - **Connect timeout.** The subscriber connects with a 1 s timeout, as the
    publisher does. Without one, a stop during a connect to an unreachable address
    waited for the OS connect timeout.
- **#7: `bus.py` leftovers.** Its module docstring said to "pass on_event callback"
  for the audit store, but there is no such parameter (`EventBus(on_event=...)` is a
  `TypeError`); it now names `audit_store=`. The unused `_SINGLETON` /
  `_SINGLETON_LOCK` globals are removed: the singleton is `_BUS` in `__init__.py`,
  behind `get_event_bus()`.
- **A channel message that was valid JSON but not an object dropped the subscriber's
  connection.** `_handle_message` called `.get()` on it, the error escaped into the
  subscriber loop, and the loop treated it as a lost connection: it disconnected and
  reconnected after a backoff delay. Such messages are now ignored.

---

## [0.1.0] — 2026-05-30

Initial release.

### Added

- **`EventBusConfig`** — connection and behaviour settings. Fields:
  `redis_url` (default `$REDIS_URL`, else `redis://localhost:6379/0`),
  `channel`, `enabled` (default true; `NODUS_EVENT_BUS_ENABLED`),
  `instance_id`, `max_buffer_size`, `reconnect_base_delay`,
  `reconnect_max_delay`. Local-only mode is `enabled=False`.

- **`Event`** — event record. Fields: `event_type`, `correlation_id`,
  `source_instance_id`, `payload` (dict), `timestamp` (timezone-aware UTC
  `datetime`).

- **`AuditStore`** — protocol: `record(event)`, `list(event_type?, limit?)`.

- **`InMemoryAuditStore`** — thread-safe in-memory `AuditStore` implementation.

- **`EventBus`** — publishes events via Redis pub/sub and records them in an
  optional audit store (`audit_store=`).
  `publish(event_type, correlation_id?, payload?)` → bool.
  `start_subscriber(notify_fn)` — background Redis subscriber thread; calls
  `notify_fn(event_type, correlation_id)`.
  `stop(timeout?)` — stops subscriber.
  `mark_rehydrated()` — ends buffering.
  `drain_buffered_events(notify_fn)` — dispatches events buffered before
  `mark_rehydrated()`; returns the count.
  `get_status()` — dict: `enabled`, `subscriber_running`, `redis_connected`,
  `buffered_events`.

- **`get_event_bus(config?, audit_store?)`** — process-level singleton.
  First call creates; subsequent calls return cached instance.

- **`reset_event_bus()`** — clears the singleton (for test isolation).

- **`publish_event(event_type, correlation_id?, payload?)`** — one-line
  convenience wrapper around `get_event_bus().publish()`.

- **Source-instance deduplication** — `source_instance_id` prevents an
  instance from re-processing its own events via Redis.

- **Pre-rehydration buffering** — events received over Redis before
  `mark_rehydrated()` is called are held in a bounded buffer and dispatched
  by `drain_buffered_events(notify_fn)`.

- **17 tests** in `tests/test_events.py`. Uses `fakeredis` to test Redis
  paths without a live server.

- **No required dependencies** — local mode is pure stdlib. Optional
  `[redis]` extra adds `redis>=4.0.0`.

No git tags or GitHub releases exist for this package; each version links to
its PyPI release.

[0.2.0]: https://github.com/Masterplanner25/nodus-events/releases/tag/v0.2.0
[0.1.0]: https://pypi.org/project/nodus-events/0.1.0/
