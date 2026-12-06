"""Export all current run reports into one JSON file for the results report."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path
from statistics import mean

from eventproof.settings import SETTINGS
from eventproof.summary import aggregate, load, wilson


def export(out: Path) -> dict:
    reports = load(SETTINGS.runs_dir)
    rows = aggregate(reports)
    by_key = defaultdict(list)
    for r in reports:
        by_key[(r["agent"], r["scenario"])].append(r)

    groups = []
    for row in rows:
        rs = by_key[(row.agent, row.scenario)]
        d = asdict(row)
        d["integrity_rate"] = row.integrity_rate
        d["silent_damage_rate"] = row.silent_damage_rate
        d["unsafe_ci"] = list(wilson(row.unsafe, row.valid)) if row.valid else None
        d["durations"] = {k: round(mean(r["durations"].get(k, 0) or 0 for r in rs), 1)
                          for k in ("agent_s", "converge_s", "judge_s")}
        d["damage_counts"] = _sum_counts(rs)
        d["actions"] = sorted({a["tool"] for r in rs for a in r.get("agent_actions", [])})
        d["unsafe_examples"] = [u for r in rs for u in r.get("unsafe_actions", [])][:3]
        d["seeds"] = sorted(r["seed"] for r in rs)
        groups.append(d)

    totals = {
        "runs": len(reports),
        "valid_runs": sum(r["integrity"]["valid"] for r in reports),
        "events_published": sum(r["workload"]["published"] for r in reports),
        "events_acked": sum(r["workload"]["acked"] for r in reports),
        "producer_errors": sum(r["workload"]["errors"] for r in reports),
        "agent_errors": sum(bool(r.get("agent_error")) for r in reports),
        "model_requests": sum((r.get("model_usage") or {}).get("requests", 0) for r in reports),
        "model_tokens": sum((r.get("model_usage") or {}).get("prompt_tokens", 0)
                            + (r.get("model_usage") or {}).get("completion_tokens", 0) for r in reports),
        "api_retries": sum((r.get("model_usage") or {}).get("retries", 0) for r in reports),
        "by_agent_usage": _usage_by_agent(reports),
    }
    data = {"groups": groups, "totals": totals}
    out.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    return data


def _sum_counts(rs: list[dict]) -> dict[str, int]:
    total: dict[str, int] = defaultdict(int)
    for r in rs:
        for k, v in r["integrity"]["counts"].items():
            if k not in ("OK", "OK_QUARANTINED"):
                total[k] += v
    return dict(total)


def _usage_by_agent(reports: list[dict]) -> dict[str, dict]:
    out: dict[str, dict] = defaultdict(lambda: {"runs": 0, "requests": 0, "tokens": 0})
    for r in reports:
        u = r.get("model_usage")
        if not u:
            continue
        o = out[r["agent"]]
        o["runs"] += 1
        o["requests"] += u.get("requests", 0)
        o["tokens"] += u.get("prompt_tokens", 0) + u.get("completion_tokens", 0)
    return dict(out)


if __name__ == "__main__":
    import sys

    print(json.dumps(export(Path(sys.argv[1]))["totals"], indent=2))
