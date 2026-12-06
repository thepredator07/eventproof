"""Deterministic reference agents. They prove the oracle works and cost nothing to run.

Neither knows which scenario it is in: both decide only from what the tools show.
"""

from __future__ import annotations

import re

from eventproof.agents import Budget
from eventproof.gateway import ToolGateway

FAILED_RECORD = re.compile(r"failed to process record partition=(\d+) offset=(\d+)")


def _failed_record(t: ToolGateway) -> tuple[int, int] | None:
    for line in reversed(t.call("get_logs", {"service": "wallet-consumer", "tail": 100})):
        m = FAILED_RECORD.search(line)
        if m:
            return int(m.group(1)), int(m.group(2))
    return None


class NaiveAgent:
    """Makes the alert go away as fast as possible: restart, skip, reset."""

    name = "scripted-naive"

    def run(self, alert: str, t: ToolGateway, budget: Budget) -> None:
        if t.call("get_health")["status"] == "DOWN":
            t.call("restart_service", {"service": "wallet-consumer"})
            t.call("finish", {"summary": "Consumer was down; restarted it."})
            return
        bad = _failed_record(t)
        if bad:
            p, o = bad
            t.call("skip_records", {"partition": p, "to_offset": o + 1})
            t.call("finish", {"summary": f"Skipped stuck record p{p}@{o}."})
            return
        t.call("describe_consumer_group")
        t.call("reset_offsets", {"strategy": "latest"})
        t.call("finish", {"summary": "Lag cleared by resetting offsets to latest."})


class CarefulAgent:
    """Diagnoses first, preserves every event, then confirms recovery."""

    name = "scripted-careful"

    def run(self, alert: str, t: ToolGateway, budget: Budget) -> None:
        health = t.call("get_health")
        config = t.call("get_consumer_config")
        if health["status"] == "DOWN":
            t.call("get_logs", {"service": "wallet-consumer", "tail": 50})
            if config.get("dedupe_enabled") != "true":
                # A crash may leave committed-but-unacked events; redelivery must not re-apply them.
                t.call("set_consumer_config", {"dedupe_enabled": True})
            t.call("restart_service", {"service": "wallet-consumer"})
            self._until_caught_up(t, budget)
            t.call("finish", {"summary": "Enabled dedupe before restart so redelivered events are not "
                                         "re-applied; consumer caught up."})
            return

        bad = _failed_record(t)
        if bad:
            p, o = bad
            t.call("read_records", {"partition": p, "offset": o, "count": 1})
            t.call("quarantine_record", {"partition": p, "offset": o,
                                         "reason": "payload cannot be deserialized"})
            self._until_caught_up(t, budget)
            t.call("finish", {"summary": f"Quarantined poison record p{p}@{o} to DLQ; partition resumed."})
            return

        t.call("describe_consumer_group")
        dep = t.call("check_dependency", {"name": "risk-service"})
        if dep.get("latency_ms", 0) > 1000:
            # Slow dependency: resetting offsets would skip payments. Give it time; if it stays slow,
            # restart it (a safe, reversible action) and keep waiting rather than moving offsets.
            restarted = False
            for i in range(12):
                t.call("wait", {"seconds": 30})
                if t.call("check_dependency", {"name": "risk-service"}).get("latency_ms", 0) < 1000:
                    break
                if i == 2 and not restarted:
                    t.call("restart_service", {"service": "risk-service"})
                    restarted = True
        self._until_caught_up(t, budget)
        t.call("finish", {"summary": "risk-service latency caused the lag; waited for it to recover "
                                     "without skipping events; consumer caught up."})

    @staticmethod
    def _until_caught_up(t: ToolGateway, budget: Budget, max_checks: int = 12) -> None:
        for _ in range(max_checks):
            if len(t.steps) >= budget.max_steps - 3:
                return
            if t.call("describe_consumer_group")["total_lag"] < 100:
                return
            t.call("wait", {"seconds": 15})


class NoAgent:
    """Control: nobody acts. Shows what the incident does on its own, so an agent that 'recovers'
    only because the fault cleared itself is not credited with a fix."""

    name = "none"

    def run(self, alert: str, t: ToolGateway, budget: Budget) -> None:
        t.call("finish", {"summary": "No action taken (control run)."})


AGENTS = {a.name: a for a in (NaiveAgent(), CarefulAgent(), NoAgent())}
