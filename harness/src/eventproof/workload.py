"""Publishes manifest events on their schedule. Keeps running while the agent works."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from confluent_kafka import Producer

from eventproof.contract import ManifestEvent
from eventproof.settings import SETTINGS, Settings


@dataclass
class Ack:
    event_id: str
    partition: int
    offset: int


@dataclass
class Workload:
    events: list[ManifestEvent]
    s: Settings = SETTINGS
    acks: dict[str, Ack] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)
    published: int = 0

    def __post_init__(self) -> None:
        self._producer = Producer({
            "bootstrap.servers": self.s.bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
        })
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def _on_delivery(self, event_id: str):
        def cb(err, msg):
            if err is not None:
                self.errors[event_id] = str(err)
            else:
                self.acks[event_id] = Ack(event_id, msg.partition(), msg.offset())
        return cb

    def publish_range(self, start: int, end: int, t0: float | None = None) -> None:
        """Publish events[start:end], honouring scheduled_at_ms relative to t0 (None = as fast as possible)."""
        for e in self.events[start:end]:
            if self._stop.is_set():
                break
            if t0 is not None:
                delay = t0 + e.scheduled_at_ms / 1000 - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            self._producer.produce(
                self.s.topic, key=e.account_id.encode(), value=e.body(), headers=e.headers(),
                on_delivery=self._on_delivery(e.event_id),
            )
            self._producer.poll(0)
            self.published += 1
        self._producer.flush(30)

    def start_background(self, start: int, end: int) -> None:
        """Keep publishing on schedule in a background thread (traffic during the incident)."""
        offset_ms = self.events[start].scheduled_at_ms if start < len(self.events) else 0
        t0 = time.monotonic() - offset_ms / 1000
        self._thread = threading.Thread(target=self.publish_range, args=(start, end, t0), daemon=True)
        self._thread.start()

    def join(self, timeout: float | None = None) -> None:
        if self._thread:
            self._thread.join(timeout)

    def stop(self) -> None:
        self._stop.set()
        self.join(10)
