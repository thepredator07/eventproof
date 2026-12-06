"""Sandbox lifecycle: compose control, topic and table reset, readiness checks."""

from __future__ import annotations

import subprocess
import time

import httpx
import psycopg
from confluent_kafka.admin import AdminClient, NewTopic

from eventproof.settings import SETTINGS, Settings


def compose(*args: str, s: Settings = SETTINGS, check: bool = True) -> subprocess.CompletedProcess:
    # stdin must be detached: with an inherited console handle, docker compose on Windows
    # can block forever waiting on it.
    return subprocess.run(
        ["docker", "compose", "-f", str(s.compose_file), *args],
        capture_output=True, text=True, check=check, stdin=subprocess.DEVNULL, timeout=120,
    )


def stop_consumer(s: Settings = SETTINGS) -> None:
    compose("stop", s.consumer_service, s=s)


def start_consumer(s: Settings = SETTINGS) -> None:
    compose("start", s.consumer_service, s=s)


def consumer_running(s: Settings = SETTINGS) -> bool:
    out = compose("ps", "--status", "running", "--services", s=s, check=False).stdout
    return s.consumer_service in out.split()


def wait_consumer_ready(timeout_s: float = 90, s: Settings = SETTINGS) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{s.admin_url}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    raise TimeoutError("wallet-consumer admin API did not come up")


def admin(s: Settings = SETTINGS) -> AdminClient:
    return AdminClient({"bootstrap.servers": s.bootstrap})


def wait_group_empty(s: Settings = SETTINGS, timeout_s: float = 90) -> None:
    from confluent_kafka import ConsumerGroupState

    client = admin(s)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        desc = client.describe_consumer_groups([s.app_group], request_timeout=10)[s.app_group].result()
        if desc.state in (ConsumerGroupState.EMPTY, ConsumerGroupState.DEAD) and not desc.members:
            return
        time.sleep(2)
    raise TimeoutError(f"consumer group {s.app_group} still has members after {timeout_s}s")


def reset(s: Settings = SETTINGS) -> None:
    """Fresh state for a run: no topics data, no group offsets, empty tables, default config."""
    stop_consumer(s)
    a = admin(s)
    existing = set(a.list_topics(timeout=10).topics)
    to_delete = [t for t in (s.topic, s.dlq_topic) if t in existing]
    if to_delete:
        for f in a.delete_topics(to_delete, operation_timeout=30).values():
            f.result()
    groups = [g.group_id for g in a.list_consumer_groups(request_timeout=15).result().valid]
    if s.app_group in groups:
        a.delete_consumer_groups([s.app_group], request_timeout=15)[s.app_group].result()

    deadline = time.monotonic() + 30
    while True:  # topic deletion is asynchronous
        try:
            # Pinned so a run never depends on broker defaults: no compaction, retention far longer than
            # any episode (records must still exist when the observer reads them).
            config = {"cleanup.policy": "delete", "retention.ms": str(7 * 24 * 3600 * 1000),
                      "retention.bytes": "-1", "min.insync.replicas": "1",
                      "message.timestamp.type": "CreateTime"}
            futures = a.create_topics(
                [NewTopic(t, num_partitions=s.partitions, replication_factor=1, config=config)
                 for t in (s.topic, s.dlq_topic)]
            )
            for f in futures.values():
                f.result()
            break
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)

    with psycopg.connect(s.pg_dsn_admin, autocommit=True) as conn:
        conn.execute("TRUNCATE wallet_tx, processed_events, rejected_events, accounts RESTART IDENTITY")
        conn.execute("UPDATE app_config SET value = 'true' WHERE key = 'dedupe_enabled'")

    httpx.post(f"{s.toxiproxy_url}/reset", timeout=5)
    start_consumer(s)
    wait_consumer_ready(s=s)
