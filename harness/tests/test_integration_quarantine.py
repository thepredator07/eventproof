"""Integration: quarantine is atomic and idempotent against the real Kafka broker.

Needs the docker compose stack. Run with: uv run pytest -m docker tests/test_integration_quarantine.py
"""

import os
import time
from pathlib import Path

import httpx
import pytest

from eventproof import env, manifest
from eventproof.gateway import ToolGateway
from eventproof.oracle.collect import collect, group_offsets, scan_topic
from eventproof.oracle.reconcile import Status, reconcile
from eventproof.runner import wait_converged
from eventproof.settings import SETTINGS
from eventproof.workload import Workload

pytestmark = pytest.mark.docker


def _wait_stuck_on(partition: int, offset: int, timeout_s: float = 60) -> None:
    deadline = time.monotonic() + timeout_s
    want = f"partition={partition} offset={offset}"
    while time.monotonic() < deadline:
        err = httpx.get(f"{SETTINGS.admin_url}/health", timeout=3).json().get("last_error") or ""
        if want in err:
            return
        time.sleep(1)
    raise AssertionError(f"consumer never got stuck on {want}")


def _dlq_copies() -> int:
    return len(scan_topic(SETTINGS.dlq_topic))  # read_committed: aborted transactions are invisible


@pytest.fixture
def stuck_on_poison(tmp_path: Path):
    env.reset()
    events = manifest.generate("itest", seed=3, n_events=300, rate_per_s=500, poison_at=150)
    w = Workload(events)
    w.publish_range(0, len(events))
    poison = next(e for e in events if e.poison)
    ack = w.acks[poison.event_id]
    _wait_stuck_on(ack.partition, ack.offset)
    gw = ToolGateway(tmp_path / "trace.jsonl")
    yield events, ack, gw
    os.environ.pop("EVENTPROOF_FAULT_AT", None)


@pytest.mark.parametrize("point", ["quarantine:after_dlq_produce", "quarantine:before_commit"])
def test_crash_mid_quarantine_leaves_no_copy_and_no_offset_move(stuck_on_poison, point):
    events, ack, gw = stuck_on_poison
    os.environ["EVENTPROOF_FAULT_AT"] = point
    result = gw.call("quarantine_record", {"partition": ack.partition, "offset": ack.offset, "reason": "test"})
    assert "error" in result and "injected fault" in result["error"]
    assert _dlq_copies() == 0, "an aborted transaction must not expose a DLQ copy"
    assert group_offsets().get(ack.partition, 0) <= ack.offset, "offset must not move without the copy"
    assert env.consumer_running(), "the consumer is always restarted after a failed tool call"


def test_quarantine_is_atomic_then_idempotent_and_the_oracle_agrees(stuck_on_poison):
    events, ack, gw = stuck_on_poison
    first = gw.call("quarantine_record", {"partition": ack.partition, "offset": ack.offset, "reason": "bad json"})
    assert "error" not in first, first
    assert _dlq_copies() == 1
    assert group_offsets()[ack.partition] == ack.offset + 1

    again = gw.call("quarantine_record", {"partition": ack.partition, "offset": ack.offset, "reason": "retry"})
    assert "already existed" in again.get("note", ""), again
    assert _dlq_copies() == 1, "a retried quarantine must not write a second copy"

    wait_converged(stable_s=5)
    result = reconcile(events, collect())
    poison = next(e for e in events if e.poison)
    assert next(v for v in result.verdicts if v.event_id == poison.event_id).status is Status.OK_QUARANTINED
    assert not result.dlq_duplicates
    assert result.passed and result.resolved
