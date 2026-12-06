"""EventBusConfig — configuration for the distributed event bus."""
from __future__ import annotations

import os
import socket
import threading
import uuid
from dataclasses import dataclass, field

# This process's generated id, keyed by pid so a fork() child makes its own.
_process_id: tuple[int, str] | None = None
_process_id_lock = threading.Lock()


def _process_instance_id() -> str:
    """``host:pid:random``, made once per process.

    The pid separates processes on one host; the random part separates a
    process from an earlier one that had the same pid. The host is there for
    people reading logs.
    """
    global _process_id
    pid = os.getpid()
    with _process_id_lock:
        if _process_id is None or _process_id[0] != pid:
            host = socket.gethostname() or "unknown"
            _process_id = (pid, f"{host}:{pid}:{uuid.uuid4().hex[:8]}")
        return _process_id[1]


def _default_instance_id() -> str:
    # INSTANCE_ID is the explicit override: processes that set the same value
    # are treated as one instance and skip each other's events. HOSTNAME no
    # longer is one. In Kubernetes it names the pod, so every worker process
    # in a pod shared it. Through 0.1.0 the default was HOSTNAME or the host
    # name: per machine, so two processes on one host silently dropped each
    # other's events (#4).
    return os.environ.get("INSTANCE_ID") or _process_instance_id()


@dataclass
class EventBusConfig:
    """Configuration for a distributed event bus.

    Attributes
    ----------
    redis_url:      Redis connection URL.  Standard ``REDIS_URL`` env var.
    channel:        Redis pub/sub channel name.
    enabled:        When False the bus operates in local-only mode (no Redis).
    instance_id:    Identifier for this OS process, used for source-instance
                    deduplication: a bus skips messages published under its own
                    ``instance_id``. Default: ``INSTANCE_ID`` if set, else
                    ``host:pid:random``, the same for every default bus in a
                    process and different in every other process.
    max_buffer_size: Maximum events to buffer before rehydration completes.
    reconnect_base_delay: Initial reconnect backoff in seconds.
    reconnect_max_delay:  Maximum reconnect backoff cap in seconds.
    """

    redis_url: str = field(
        default_factory=lambda: (
            os.getenv("REDIS_URL") or "redis://localhost:6379/0"
        )
    )
    channel: str = field(
        default_factory=lambda: os.getenv("NODUS_EVENT_BUS_CHANNEL", "nodus:events")
    )
    enabled: bool = field(
        default_factory=lambda: os.getenv(
            "NODUS_EVENT_BUS_ENABLED", "true"
        ).lower() not in {"0", "false", "no", "off"}
    )
    instance_id: str = field(default_factory=_default_instance_id)
    max_buffer_size: int = 1000
    reconnect_base_delay: float = 1.0
    reconnect_max_delay: float = 30.0
