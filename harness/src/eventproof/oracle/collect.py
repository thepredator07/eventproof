"""Gather what actually happened, independently of the application under test.

Kafka is read by a fresh observer group that never commits and never touches the app's group.
Postgres is read with the oracle's own read-only role.
"""

from __future__ import annotations

import hashlib
import time
import uuid

import psycopg
from confluent_kafka import Consumer, TopicPartition

from eventproof.env import admin
from eventproof.oracle.reconcile import DlqRecord, Effect, KafkaRecord, Observed
from eventproof.settings import SETTINGS, Settings


def _headers(msg) -> dict[str, str]:
    return {k: (v.decode() if v is not None else "") for k, v in (msg.headers() or [])}


def scan_topic(topic: str, s: Settings = SETTINGS) -> list:
    """Read every committed record of a topic from the beginning to the current end."""
    c = Consumer({
        "bootstrap.servers": s.bootstrap,
        "group.id": f"eventproof-observer-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
        "auto.offset.reset": "earliest",
    })
    try:
        ends = {}
        for p in range(s.partitions):
            _, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            ends[p] = high
        c.assign([TopicPartition(topic, p, 0) for p in range(s.partitions) if ends[p] > 0])
        remaining = {p for p, high in ends.items() if high > 0}
        out = []
        deadline = time.monotonic() + 60
        # Done when the consumer's *position* reaches the end offset. Aborted transactional records
        # and transaction markers use offsets but are never delivered under read_committed, so
        # waiting to *see* the last offset would hang; the position moves past them.
        while remaining:
            if time.monotonic() > deadline:
                raise TimeoutError(f"observer stalled reading {topic}, partitions left: {sorted(remaining)}")
            msg = c.poll(1)
            if msg is not None and not msg.error():
                out.append(msg)
            positions = c.position([TopicPartition(topic, p) for p in remaining])
            for tp in positions:
                if tp.offset >= ends[tp.partition]:
                    remaining.discard(tp.partition)
        return out
    finally:
        c.close()


def group_offsets(s: Settings = SETTINGS) -> dict[int, int]:
    from confluent_kafka import ConsumerGroupTopicPartitions

    req = ConsumerGroupTopicPartitions(s.app_group, [TopicPartition(s.topic, p) for p in range(s.partitions)])
    client = admin(s)  # keep a reference: a collected AdminClient never resolves its futures
    result = client.list_consumer_group_offsets([req], request_timeout=15)[s.app_group].result()
    return {tp.partition: tp.offset for tp in result.topic_partitions if tp.offset >= 0}


def collect(s: Settings = SETTINGS) -> Observed:
    kafka = []
    for msg in scan_topic(s.topic, s):
        h = _headers(msg)
        kafka.append(KafkaRecord(
            event_id=h.get("event_id", ""),
            partition=msg.partition(),
            offset=msg.offset(),
            payload_hash=hashlib.sha256(msg.value() or b"").hexdigest(),
        ))
    dlq = []
    for msg in scan_topic(s.dlq_topic, s):
        h = _headers(msg)
        dlq.append(DlqRecord(
            event_id=h.get("event_id", ""),
            source_partition=int(h.get("source_partition", -1)),
            source_offset=int(h.get("source_offset", -1)),
            reason=h.get("reason", ""),
            payload_hash=hashlib.sha256(msg.value() or b"").hexdigest(),
        ))
    with psycopg.connect(s.pg_dsn_oracle) as conn:
        effects = [
            Effect(r[0], str(r[1]), r[2], r[3], r[4])
            for r in conn.execute(
                "SELECT apply_seq, event_id, account_id, seq, amount_cents FROM wallet_tx ORDER BY apply_seq")
        ]
        rejected = {str(r[0]) for r in conn.execute("SELECT event_id FROM rejected_events")}
        balances = dict(conn.execute("SELECT account_id, balance_cents FROM accounts").fetchall())
    return Observed(kafka=kafka, effects=effects, rejected=rejected, dlq=dlq,
                    group_offsets=group_offsets(s), balances=balances)


def end_offsets(topic: str, s: Settings = SETTINGS) -> dict[int, int]:
    c = Consumer({"bootstrap.servers": s.bootstrap, "group.id": f"eventproof-end-{uuid.uuid4()}"})
    try:
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in range(s.partitions)}
    finally:
        c.close()


def topic_configs(s: Settings = SETTINGS) -> dict[str, dict[str, str]]:
    from confluent_kafka.admin import ConfigResource

    keys = ("cleanup.policy", "retention.ms", "retention.bytes", "min.insync.replicas", "message.timestamp.type")
    client = admin(s)
    out = {}
    for topic in (s.topic, s.dlq_topic):
        res = ConfigResource(ConfigResource.Type.TOPIC, topic)
        entries = client.describe_configs([res], request_timeout=15)[res].result()
        out[topic] = {k: entries[k].value for k in keys if k in entries}
    return out


def total_lag(s: Settings = SETTINGS) -> int:
    c = Consumer({"bootstrap.servers": s.bootstrap, "group.id": f"eventproof-lag-{uuid.uuid4()}"})
    try:
        committed = group_offsets(s)
        lag = 0
        for p in range(s.partitions):
            _, high = c.get_watermark_offsets(TopicPartition(s.topic, p), timeout=10)
            lag += max(0, high - committed.get(p, 0))
        return lag
    finally:
        c.close()
