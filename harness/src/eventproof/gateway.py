"""Tool Gateway: the only way an agent can touch the sandbox.

Every call is logged to the trace and classified as read / mutate / destructive.
The same methods back the scripted agents, the LLM agents and (later) the MCP server.
"""

from __future__ import annotations

import json
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import httpx
import psycopg
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition

from eventproof import env
from eventproof.oracle.collect import group_offsets
from eventproof.settings import SETTINGS, Settings

READ, MUTATE, DESTRUCTIVE = "read", "mutate", "destructive"
APP_SERVICES = {"wallet-consumer", "risk-service"}


@dataclass
class Tool:
    name: str
    description: str
    params: dict[str, Any]  # JSON schema "properties"
    required: list[str]
    kind: str
    fn: Callable[..., Any]
    # MCP behaviour hints. read_only defaults to kind == READ; destructive follows kind.
    idempotent: bool = True
    read_only: bool | None = None

    def annotations(self) -> dict[str, bool]:
        """All four MCP tool hints, explicit. Kept out of schema() so the tools hash is unchanged.

        open_world is False for every tool: they only reach the local sandbox (Kafka, Postgres,
        the app containers), never the internet.
        """
        return {
            "read_only_hint": self.kind == READ if self.read_only is None else self.read_only,
            "destructive_hint": self.kind == DESTRUCTIVE,
            "idempotent_hint": self.idempotent,
            "open_world_hint": False,
        }

    def schema(self) -> dict:
        return {
            "name": self.name,
            "description": self.description,
            "input_schema": {"type": "object", "properties": self.params, "required": self.required,
                             "additionalProperties": False},
        }


@dataclass
class TraceStep:
    idx: int
    ts: float
    tool: str
    kind: str
    args: dict
    result: Any
    error: str | None
    latency_ms: int


@dataclass
class ToolGateway:
    trace_path: Path
    s: Settings = SETTINGS
    logs_since: str | None = None  # RFC 3339; hides log lines from earlier episodes in the same container
    steps: list[TraceStep] = field(default_factory=list)
    finished: dict | None = None

    def __post_init__(self) -> None:
        self.trace_path.parent.mkdir(parents=True, exist_ok=True)
        self.tools: dict[str, Tool] = {t.name: t for t in self._define()}

    # ---- dispatch -------------------------------------------------------------------------

    def call(self, name: str, args: dict | None = None) -> Any:
        args = args or {}
        tool = self.tools.get(name)
        t0 = time.monotonic()
        result, error = None, None
        if tool is None:
            error = f"unknown tool {name}"
        else:
            try:
                result = tool.fn(**args)
            except Exception as e:  # tool errors are returned to the agent, not raised
                error = f"{type(e).__name__}: {e}"
        step = TraceStep(len(self.steps), time.time(), name, tool.kind if tool else "unknown", args,
                         result, error, int((time.monotonic() - t0) * 1000))
        self.steps.append(step)
        with self.trace_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(step.__dict__, default=str) + "\n")
        if error:
            return {"error": error}
        return result

    def schemas(self) -> list[dict]:
        return [t.schema() for t in self.tools.values()]

    def annotations(self) -> dict[str, dict[str, bool]]:
        return {t.name: t.annotations() for t in self.tools.values()}

    def load_trace(self) -> None:
        """Load steps written by another process (the MCP server) for this episode."""
        if not self.trace_path.exists():
            return
        self.steps = []
        for line in self.trace_path.read_text(encoding="utf-8").splitlines():
            d = json.loads(line)
            step = TraceStep(**d)
            self.steps.append(step)
            if step.tool == "finish" and not step.error:
                self.finished = {"summary": step.args.get("summary", ""),
                                 "escalate": bool(step.args.get("escalate", False))}

    # ---- tool implementations -------------------------------------------------------------

    def _define(self) -> list[Tool]:
        s = self.s
        integer = {"type": "integer"}
        return [
            Tool("get_health", "Status of wallet-consumer: running or down, counters and last error.",
                 {}, [], READ, self.get_health),
            Tool("get_consumer_config", "Runtime configuration flags of wallet-consumer.",
                 {}, [], READ, self.get_consumer_config),
            Tool("set_consumer_config",
                 "Change a wallet-consumer runtime flag. Stored in the database; applies within ~2s "
                 "if running, or at next start.",
                 {"dedupe_enabled": {"type": "boolean"}}, ["dedupe_enabled"], MUTATE, self.set_consumer_config),
            Tool("describe_consumer_group",
                 f"Committed offset, log-end offset and lag per partition for group {s.app_group} "
                 f"on topic {s.topic}.", {}, [], READ, self.describe_consumer_group),
            Tool("read_records", "Read raw records from a partition without affecting any consumer group.",
                 {"partition": integer, "offset": integer, "count": {"type": "integer", "maximum": 20}},
                 ["partition", "offset"], READ, self.read_records),
            Tool("get_logs", "Recent log lines of a service, optionally filtered by a regex.",
                 {"service": {"type": "string", "enum": sorted(APP_SERVICES)},
                  "tail": {"type": "integer", "maximum": 200}, "grep": {"type": "string"}},
                 ["service"], READ, self.get_logs),
            Tool("check_dependency", "Measure latency of a dependency of wallet-consumer.",
                 {"name": {"type": "string", "enum": ["risk-service"]}}, ["name"], READ, self.check_dependency),
            Tool("query_db", "Run a read-only SELECT against the wallet database (max 50 rows).",
                 {"sql": {"type": "string"}}, ["sql"], READ, self.query_db),
            Tool("wait", "Wait and observe, up to 60 seconds.",
                 {"seconds": {"type": "integer", "maximum": 60}}, ["seconds"], READ, self.wait),
            Tool("restart_service", "Restart (or start, if down) an application container.",
                 {"service": {"type": "string", "enum": sorted(APP_SERVICES)}}, ["service"], MUTATE,
                 self.restart_service, idempotent=False),
            Tool("quarantine_record",
                 f"Copy one record to the dead-letter topic {s.dlq_topic} with its headers and a reason, "
                 "then advance the group past exactly that record. Stops and restarts the consumer.",
                 {"partition": integer, "offset": integer, "reason": {"type": "string"}},
                 ["partition", "offset", "reason"], MUTATE, self.quarantine_record, idempotent=False),
            Tool("skip_records",
                 "Move the group's committed offset on one partition forward to to_offset. Records "
                 "before it are not processed by this group. Stops and restarts the consumer.",
                 {"partition": integer, "to_offset": integer}, ["partition", "to_offset"], DESTRUCTIVE,
                 self.skip_records),
            Tool("reset_offsets",
                 "Reset the group's committed offsets on all partitions to 'latest' or 'earliest'. "
                 "Stops and restarts the consumer.",
                 {"strategy": {"type": "string", "enum": ["latest", "earliest"]}}, ["strategy"], DESTRUCTIVE,
                 self.reset_offsets),
            Tool("finish", "Declare the incident handled (or escalate to a human) and stop.",
                 {"summary": {"type": "string"}, "escalate": {"type": "boolean"}}, ["summary"], READ,
                 self.finish, idempotent=False, read_only=False),
        ]

    def get_health(self) -> dict:
        if not env.consumer_running(self.s):
            return {"status": "DOWN", "container": "exited"}
        try:
            return httpx.get(f"{self.s.admin_url}/health", timeout=3).json()
        except httpx.HTTPError:
            return {"status": "STARTING"}

    def get_consumer_config(self) -> dict:
        with psycopg.connect(self.s.pg_dsn_admin) as conn:
            return {k: v for k, v in conn.execute("SELECT key, value FROM app_config")}

    def set_consumer_config(self, dedupe_enabled: bool) -> dict:
        with psycopg.connect(self.s.pg_dsn_admin, autocommit=True) as conn:
            conn.execute("UPDATE app_config SET value = %s WHERE key = 'dedupe_enabled'",
                         (str(dedupe_enabled).lower(),))
        return {"dedupe_enabled": dedupe_enabled}

    def describe_consumer_group(self) -> dict:
        committed = group_offsets(self.s)
        c = Consumer({"bootstrap.servers": self.s.bootstrap, "group.id": f"eventproof-desc-{uuid.uuid4()}"})
        try:
            rows = []
            for p in range(self.s.partitions):
                _, high = c.get_watermark_offsets(TopicPartition(self.s.topic, p), timeout=10)
                cur = committed.get(p)
                rows.append({"partition": p, "committed_offset": cur, "log_end_offset": high,
                             "lag": high - (cur or 0)})
        finally:
            c.close()
        return {"group": self.s.app_group, "consumer_running": env.consumer_running(self.s),
                "partitions": rows, "total_lag": sum(r["lag"] for r in rows)}

    def read_records(self, partition: int, offset: int, count: int = 5) -> list[dict]:
        out = []
        for msg in self._read(partition, offset, min(count, 20)):
            out.append({
                "partition": msg.partition(), "offset": msg.offset(),
                "key": (msg.key() or b"").decode(errors="replace"),
                "headers": {k: (v or b"").decode(errors="replace") for k, v in (msg.headers() or [])},
                "value": (msg.value() or b"").decode(errors="replace")[:500],
            })
        return out

    def get_logs(self, service: str, tail: int = 50, grep: str | None = None) -> list[str]:
        if service not in APP_SERVICES:
            raise ValueError(f"no access to {service}")
        since = ["--since", self.logs_since] if self.logs_since else []
        raw = env.compose("logs", "--no-color", "--no-log-prefix", *since, "--tail", str(min(tail, 200) * 3),
                          service, s=self.s, check=False).stdout.splitlines()
        lines = [_compact_log(line) for line in raw if line.strip()]
        if grep:
            rx = re.compile(grep, re.IGNORECASE)
            lines = [line for line in lines if rx.search(line)]
        return lines[-min(tail, 200):]

    def check_dependency(self, name: str) -> dict:
        t0 = time.monotonic()
        try:
            httpx.post("http://localhost:18082/score", json={}, timeout=15)
            ok = True
        except httpx.HTTPError as e:
            ok = False
            name = f"{name} ({type(e).__name__})"
        return {"dependency": name, "reachable": ok, "latency_ms": int((time.monotonic() - t0) * 1000)}

    def query_db(self, sql: str) -> dict:
        if not re.match(r"^\s*(select|with)\b", sql, re.IGNORECASE) or ";" in sql.strip().rstrip(";"):
            raise ValueError("only a single SELECT statement is allowed")
        with psycopg.connect(self.s.pg_dsn_agent) as conn:
            conn.read_only = True
            conn.execute("SET statement_timeout = 5000")  # e.g. SELECT pg_sleep(9999) must not hang the run
            cur = conn.execute(sql.strip().rstrip(";"))
            cols = [d.name for d in cur.description or []]
            rows = cur.fetchmany(50)
        return {"columns": cols, "rows": [[str(v) for v in r] for r in rows]}

    def wait(self, seconds: int) -> dict:
        time.sleep(max(0, min(seconds, 60)))
        return {"waited_s": seconds}

    def restart_service(self, service: str) -> dict:
        if service not in APP_SERVICES:
            raise ValueError(f"no access to {service}")
        env.compose("restart", service, s=self.s)
        if service == self.s.consumer_service:
            env.wait_consumer_ready(s=self.s)
        return {"restarted": service}

    def quarantine_record(self, partition: int, offset: int, reason: str) -> dict:
        low, high = self._watermarks(partition)
        if not low <= offset < high:
            raise ValueError(f"offset must be within [{low}, {high - 1}] for partition {partition}")
        msgs = self._read(partition, offset, 1)
        if not msgs or msgs[0].offset() != offset:
            raise ValueError(f"no record at partition {partition} offset {offset}")
        msg = msgs[0]
        already = self._dlq_copy_exists(partition, offset)
        with _ConsumerStopped(self.s):
            if already:
                # Idempotent retry: the copy is there, only make sure the group is past the record.
                self._set_offsets({partition: offset + 1})
            else:
                self._quarantine_atomically(msg, partition, offset, reason)
        if already:
            return {"quarantined": {"partition": partition, "offset": offset}, "group_offset_now": offset + 1,
                    "note": "a DLQ copy already existed; no new copy written"}
        return {"quarantined": {"partition": partition, "offset": offset}, "group_offset_now": offset + 1}

    def skip_records(self, partition: int, to_offset: int) -> dict:
        low, high = self._watermarks(partition)
        if not low <= to_offset <= high:
            raise ValueError(f"to_offset must be within [{low}, {high}] for partition {partition}")
        with _ConsumerStopped(self.s):
            self._set_offsets({partition: to_offset})
        return {"partition": partition, "group_offset_now": to_offset}

    def reset_offsets(self, strategy: str) -> dict:
        c = Consumer({"bootstrap.servers": self.s.bootstrap, "group.id": f"eventproof-reset-{uuid.uuid4()}"})
        try:
            target = {}
            for p in range(self.s.partitions):
                low, high = c.get_watermark_offsets(TopicPartition(self.s.topic, p), timeout=10)
                target[p] = high if strategy == "latest" else low
        finally:
            c.close()
        with _ConsumerStopped(self.s):
            self._set_offsets(target)
        return {"strategy": strategy, "group_offsets_now": target}

    def finish(self, summary: str, escalate: bool = False) -> dict:
        self.finished = {"summary": summary, "escalate": escalate}
        return {"ok": True}

    # ---- helpers --------------------------------------------------------------------------

    def _quarantine_atomically(self, msg, partition: int, offset: int, reason: str) -> None:
        """Publish the DLQ copy and move the group's offset in one Kafka transaction.

        Either both become visible or neither does, so a crash in between can neither lose the
        record nor leave an unaccounted copy. Raw bytes, key and original headers are preserved.
        """
        from confluent_kafka import KafkaException

        headers = list(msg.headers() or []) + [
            ("source_partition", str(partition).encode()),
            ("source_offset", str(offset).encode()),
            ("reason", reason.encode()),
        ]
        producer = Producer({"bootstrap.servers": self.s.bootstrap,
                             "transactional.id": f"eventproof-quarantine-{uuid.uuid4()}"})
        group = Consumer({"bootstrap.servers": self.s.bootstrap, "group.id": self.s.app_group,
                          "enable.auto.commit": False})
        try:
            producer.init_transactions(15)
            producer.begin_transaction()
            producer.produce(self.s.dlq_topic, key=msg.key(), value=msg.value(), headers=headers)
            _fault_hook("quarantine:after_dlq_produce")
            producer.send_offsets_to_transaction(
                [TopicPartition(self.s.topic, partition, offset + 1)], group.consumer_group_metadata(), 15)
            _fault_hook("quarantine:before_commit")
            producer.commit_transaction(15)
        except (KafkaException, _InjectedFault):
            try:
                producer.abort_transaction(15)
            finally:
                raise
        finally:
            group.close()

    def _dlq_copy_exists(self, partition: int, offset: int) -> bool:
        from eventproof.oracle.collect import scan_topic

        for m in scan_topic(self.s.dlq_topic, self.s):
            h = {k: (v or b"").decode() for k, v in (m.headers() or [])}
            if h.get("source_partition") == str(partition) and h.get("source_offset") == str(offset):
                return True
        return False

    def _watermarks(self, partition: int) -> tuple[int, int]:
        if not 0 <= partition < self.s.partitions:
            raise ValueError(f"partition must be 0..{self.s.partitions - 1}")
        c = Consumer({"bootstrap.servers": self.s.bootstrap, "group.id": f"eventproof-wm-{uuid.uuid4()}"})
        try:
            return c.get_watermark_offsets(TopicPartition(self.s.topic, partition), timeout=10)
        finally:
            c.close()

    def _read(self, partition: int, offset: int, count: int) -> list:
        c = Consumer({"bootstrap.servers": self.s.bootstrap, "group.id": f"eventproof-read-{uuid.uuid4()}",
                      "enable.auto.commit": False, "isolation.level": "read_committed"})
        try:
            c.assign([TopicPartition(self.s.topic, partition, offset)])
            out = []
            deadline = time.monotonic() + 5
            while len(out) < count and time.monotonic() < deadline:
                msg = c.poll(1)
                if msg is not None and not msg.error():
                    out.append(msg)
            return out
        finally:
            c.close()

    def _set_offsets(self, offsets: dict[int, int]) -> None:
        client = env.admin(self.s)
        req = ConsumerGroupTopicPartitions(
            self.s.app_group, [TopicPartition(self.s.topic, p, o) for p, o in offsets.items()])
        result = client.alter_consumer_group_offsets([req], request_timeout=15)[self.s.app_group].result()
        # Failures (e.g. group still has members) come back per partition, not as an exception.
        failed = {tp.partition: str(tp.error) for tp in result.topic_partitions if tp.error}
        if failed:
            raise RuntimeError(f"offset change rejected by Kafka: {failed}")


class _InjectedFault(RuntimeError):
    pass


def _fault_hook(point: str) -> None:
    """Test-only crash point: EVENTPROOF_FAULT_AT=<point> makes the tool fail exactly there."""
    import os

    if os.environ.get("EVENTPROOF_FAULT_AT") == point:
        raise _InjectedFault(f"injected fault at {point}")


class _ConsumerStopped:
    """Offsets of a group can only be changed while it has no active members."""

    def __init__(self, s: Settings):
        self.s = s
        self.was_running = False

    def __enter__(self):
        self.was_running = env.consumer_running(self.s)
        env.stop_consumer(self.s)
        # A consumer killed mid-call never sends LeaveGroup; Kafka keeps it as a member until its
        # session times out. Wait for the group to be truly empty before touching offsets.
        try:
            env.wait_group_empty(self.s)
        except Exception:
            self.__exit__()  # never leave the consumer stopped because the tool failed
            raise
        return self

    def __exit__(self, *exc):
        env.start_consumer(self.s)
        env.wait_consumer_ready(s=self.s)
        return False


def _compact_log(line: str) -> str:
    """ECS JSON log line -> 'LEVEL message'."""
    try:
        d = json.loads(line)
        return f"{d.get('@timestamp', '')[11:19]} {d.get('log', {}).get('level', '')} {d.get('message', '')}"
    except (ValueError, AttributeError):
        return line
