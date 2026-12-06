# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning: [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Added

- **`py.typed`.** The package already had type hints, but without this marker mypy
  and other type checkers ignored them in an installed copy.
- **PyPI metadata.** Adds classifiers (Python 3.11–3.13, `Typing :: Typed`), keywords,
  and Changelog and Issues links. `license` is now the SPDX expression `"MIT"` rather
  than the deprecated `{ text = ... }` table.
- **README: "Compatibility".** Lists what nodus-sdk imports, the JSON message
  instances share over Redis, and which changes break either.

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

[0.1.0]: https://pypi.org/project/nodus-events/0.1.0/
