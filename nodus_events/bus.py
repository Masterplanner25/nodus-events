"""EventBus — distributed event emission with Redis pub/sub and local fallback.

Key behaviours:
- Source-instance dedup: skip messages where source matches this instance's ID
- Pre-rehydration buffer: queue events received before mark_rehydrated() is called
- Exponential reconnect backoff: 1s → 30s cap on subscriber thread
- Graceful degradation: Redis unavailable → publishing pauses after 3 straight
  failures and retries after a backoff (never raises to callers)
- Optional AuditStore: pass ``EventBus(config, audit_store=...)`` to record every
  published event locally
- Subscribers get ``(event_type, correlation_id)``, or with ``with_payload=True``
  also the payload

The process-level singleton is ``nodus_events.get_event_bus()``, in
``__init__.py``.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from typing import Callable, Optional

from .audit import AuditStore, Event, InMemoryAuditStore
from .config import EventBusConfig

logger = logging.getLogger(__name__)

# How long the subscriber waits for a message before checking whether it has
# been asked to stop. It bounds how long stop() takes once subscribed (#3).
_POLL_SECONDS = 0.2
# The subscriber's connect timeout, as the publisher's: without one a connect
# to an unreachable Redis waits for the OS timeout, and stop() with it.
_CONNECT_TIMEOUT_SECONDS = 1

# notify_fn(event_type, correlation_id), or with with_payload=True
# notify_fn(event_type, correlation_id, payload).
_NOTIFY_FN_TYPE = Callable[..., int]


class EventBus:
    """Thin, non-fatal wrapper around Redis pub/sub.

    Args:
        config:     ``EventBusConfig`` for Redis URL, channel, and instance ID.
        audit_store: Optional store for persisting all emitted events.
    """

    def __init__(
        self,
        config: Optional[EventBusConfig] = None,
        *,
        audit_store: Optional[AuditStore] = None,
    ) -> None:
        self._config = config or EventBusConfig()
        self._audit = audit_store
        # The configuration switch. It never changes at runtime: failures pause
        # publishing (below) instead. Through 0.1.0, 3 failed publishes set
        # this to False for the life of the process, so the bus never
        # recovered when Redis did (#5).
        self._enabled = self._config.enabled
        self._pub_lock = threading.Lock()
        self._pub_client = None
        self._subscriber_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._consecutive_failures = 0
        self._max_failures = 3
        # After _max_failures straight failures, publish() returns False
        # without trying until _paused_until (monotonic seconds), then tries
        # once. The pause starts at reconnect_base_delay and doubles on each
        # failed retry, up to reconnect_max_delay, the subscriber's backoff.
        self._paused_until: Optional[float] = None
        self._pause_delay = self._config.reconnect_base_delay
        # (event_type, correlation_id, payload): the payload is kept so a
        # drained event carries the same data as a live one (#6).
        self._pre_rehydration_buffer: list[tuple[str, Optional[str], dict]] = []
        self._buffer_lock = threading.Lock()
        self._rehydrated = False

    # ── Publisher ──────────────────────────────────────────────────────────────

    def _monotonic(self) -> float:
        return time.monotonic()

    def _get_pub_client(self):
        if self._pub_client is None:
            import redis as _redis  # noqa: PLC0415
            self._pub_client = _redis.from_url(
                self._config.redis_url,
                decode_responses=True,
                socket_connect_timeout=1,
                socket_timeout=1,
            )
        return self._pub_client

    def publish(
        self,
        event_type: str,
        *,
        correlation_id: Optional[str] = None,
        payload: Optional[dict] = None,
    ) -> bool:
        """Publish *event_type* to all instances via Redis pub/sub.

        Never raises — returns False on any error. After 3 consecutive
        failures, publishing pauses: calls return False at once, without
        trying Redis, until a backoff (``reconnect_base_delay`` doubling up to
        ``reconnect_max_delay``) has passed. Then one call tries again, and a
        success ends the pause.
        """
        event = Event(
            event_type=event_type,
            correlation_id=correlation_id,
            source_instance_id=self._config.instance_id,
            payload=dict(payload or {}),
        )
        if self._audit is not None:
            try:
                self._audit.record(event)
            except Exception:
                pass

        if not self._enabled:
            return False

        message = json.dumps({
            "event_type": event_type,
            "correlation_id": correlation_id,
            "source_instance_id": self._config.instance_id,
            "payload": payload or {},
        })

        with self._pub_lock:
            if self._paused_until is not None and self._monotonic() < self._paused_until:
                return False
            try:
                client = self._get_pub_client()
                client.publish(self._config.channel, message)
            except Exception as exc:
                self._consecutive_failures += 1
                self._pub_client = None
                if self._consecutive_failures >= self._max_failures:
                    self._paused_until = self._monotonic() + self._pause_delay
                    logger.warning(
                        "[EventBus] publishing paused for %.1fs after %d consecutive failures: %s",
                        self._pause_delay, self._consecutive_failures, exc,
                    )
                    self._pause_delay = min(self._pause_delay * 2, self._config.reconnect_max_delay)
                else:
                    logger.warning("[EventBus] publish failed: %s", exc)
                return False
            if self._paused_until is not None:
                logger.info("[EventBus] publishing resumed")
            self._consecutive_failures = 0
            self._paused_until = None
            self._pause_delay = self._config.reconnect_base_delay
            return True

    # ── Subscriber ────────────────────────────────────────────────────────────

    def start_subscriber(
        self, notify_fn: _NOTIFY_FN_TYPE, *, with_payload: bool = False
    ) -> None:
        """Start the background subscriber daemon thread.

        Args:
            notify_fn: Called for each received message, from the daemon
                       thread, with ``(event_type, correlation_id)``, or with
                       ``(event_type, correlation_id, payload)`` when
                       *with_payload* is true. Should return the number of
                       listeners notified.
            with_payload: Also pass the published ``payload`` dict (``{}``
                       when the message has none). Off by default so existing
                       two-argument callbacks keep working. Through 0.1.0
                       the payload was published but never delivered (#6).
        """
        if not self._enabled:
            return
        if self._subscriber_thread is not None and self._subscriber_thread.is_alive():
            return
        self._stop_event.clear()
        self._subscriber_thread = threading.Thread(
            target=self._subscriber_loop,
            args=(notify_fn, with_payload),
            name="nodus-event-bus-subscriber",
            daemon=True,
        )
        self._subscriber_thread.start()
        logger.info("[EventBus] subscriber started (channel=%s)", self._config.channel)

    def stop_subscriber(self) -> None:
        """Ask the subscriber thread to stop, without waiting for it. Once
        subscribed it exits within about 0.2 s; while waiting to reconnect, at
        once; while connecting, when the attempt ends (at most 1 s)."""
        self._stop_event.set()

    def stop(self, timeout: Optional[float] = None) -> None:
        """Stop the subscriber thread and wait for it, at most *timeout*
        seconds. Once subscribed, the thread checks for the request every
        0.2 s and closes its Redis connection on the way out, so this returns
        promptly whether or not messages arrive. A stop during a reconnect
        backoff is immediate, and one during a connection attempt waits for
        it (at most 1 s). Through 0.1.0 the thread only noticed
        the request when a message arrived, so ``stop()`` without a timeout
        could block indefinitely, and with one, it returned with the thread
        still running (#3)."""
        self._stop_event.set()
        t = self._subscriber_thread
        if t is not None:
            t.join(timeout=timeout)
        self._subscriber_thread = None
        self._pub_client = None

    def mark_rehydrated(self) -> None:
        """Signal that startup rehydration is complete.

        Call this after all waiting flows/runs have been re-registered.
        Any events buffered before this call will be drained on the next
        ``drain_buffered_events()`` call.
        """
        self._rehydrated = True

    def drain_buffered_events(
        self, notify_fn: _NOTIFY_FN_TYPE, *, with_payload: bool = False
    ) -> int:
        """Dispatch all pre-rehydration buffered events.

        *with_payload* works as for :meth:`start_subscriber`: the buffer keeps
        each event's payload, so a drained event carries the same data as one
        delivered live.

        Returns:
            Number of events drained.
        """
        with self._buffer_lock:
            pending = list(self._pre_rehydration_buffer)
            self._pre_rehydration_buffer.clear()
        if not pending:
            return 0
        dispatched = 0
        for event_type, correlation_id, payload in pending:
            try:
                self._notify(notify_fn, with_payload, event_type, correlation_id, payload)
                dispatched += 1
            except Exception as exc:
                logger.warning("[EventBus] drain notify failed: %s", exc)
        return dispatched

    def get_status(self) -> dict:
        """``enabled`` is the configuration switch. ``publish_paused`` is true
        while failed publishes have paused publishing, and
        ``publish_retry_in`` gives the seconds until the next attempt (``None``
        when not paused)."""
        with self._pub_lock:
            paused_until = self._paused_until
        retry_in = None
        if paused_until is not None:
            retry_in = max(0.0, paused_until - self._monotonic())
        return {
            "enabled": self._enabled,
            "publish_paused": paused_until is not None,
            "publish_retry_in": retry_in,
            "subscriber_running": bool(
                self._subscriber_thread and self._subscriber_thread.is_alive()
            ),
            "redis_connected": self._is_redis_connected(),
            "buffered_events": len(self._pre_rehydration_buffer),
        }

    # ── Private ────────────────────────────────────────────────────────────────

    def _is_redis_connected(self) -> bool:
        if not self._enabled:
            return False
        try:
            client = self._get_pub_client()
            client.ping()
            return True
        except Exception:
            return False

    @staticmethod
    def _notify(
        notify_fn: _NOTIFY_FN_TYPE,
        with_payload: bool,
        event_type: str,
        correlation_id: Optional[str],
        payload: dict,
    ) -> None:
        """The one place a callback is invoked, so the live and the drain paths
        pass the same arguments."""
        if with_payload:
            notify_fn(event_type, correlation_id, payload)
        else:
            notify_fn(event_type, correlation_id)

    def _subscriber_loop(self, notify_fn: _NOTIFY_FN_TYPE, with_payload: bool = False) -> None:
        import redis as _redis  # noqa: PLC0415
        delay = self._config.reconnect_base_delay

        while not self._stop_event.is_set():
            pubsub = None
            try:
                r = _redis.from_url(
                    self._config.redis_url,
                    decode_responses=True,
                    socket_connect_timeout=_CONNECT_TIMEOUT_SECONDS,
                )
                pubsub = r.pubsub(ignore_subscribe_messages=True)
                pubsub.subscribe(self._config.channel)
                delay = self._config.reconnect_base_delay
                # Poll instead of blocking in listen(), so a stop request is
                # seen within _POLL_SECONDS even on a quiet channel (#3).
                while not self._stop_event.is_set():
                    message = pubsub.get_message(timeout=_POLL_SECONDS)
                    if message is None or message.get("type") != "message":
                        continue
                    self._handle_message(message.get("data", ""), notify_fn, with_payload)
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.warning("[EventBus] subscriber lost connection (%s) — reconnect in %.1fs", exc, delay)
                # wait() rather than sleep(), so stop() also ends the backoff.
                self._stop_event.wait(delay)
                delay = min(delay * 2, self._config.reconnect_max_delay)
            finally:
                if pubsub is not None:
                    try:
                        pubsub.close()
                    except Exception:
                        pass

    def _handle_message(
        self, data: str, notify_fn: _NOTIFY_FN_TYPE, with_payload: bool = False
    ) -> None:
        try:
            message = json.loads(data)
        except (json.JSONDecodeError, TypeError):
            return
        if not isinstance(message, dict):
            return

        # Skip own-instance messages
        source = message.get("source_instance_id")
        if source == self._config.instance_id:
            return

        event_type = message.get("event_type")
        if not event_type or not isinstance(event_type, str):
            return

        correlation_id: Optional[str] = message.get("correlation_id") or None
        # The event's own data (#6). Not a dict: treat as no payload, as the
        # publisher sends {} when it has none.
        payload = message.get("payload")
        if not isinstance(payload, dict):
            payload = {}

        if not self._rehydrated:
            with self._buffer_lock:
                if len(self._pre_rehydration_buffer) < self._config.max_buffer_size:
                    self._pre_rehydration_buffer.append((event_type, correlation_id, payload))
            return

        try:
            self._notify(notify_fn, with_payload, event_type, correlation_id, payload)
        except Exception as exc:
            logger.warning("[EventBus] notify_fn failed: %s", exc)
