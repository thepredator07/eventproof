"""Collect valid run reports from runs/ into results/ and print a Markdown summary table.

Usage (from the repo root):
    harness/.venv/Scripts/python tools/build_results.py        # Windows
    harness/.venv/bin/python tools/build_results.py            # Linux / macOS

A run is excluded from the published results when its folder name starts with INVALID-
(the harness or the network failed, not the agent) or when the agent raised an error.
Excluded runs are listed in results/excluded.csv with the reason, so nothing is hidden.
"""

from __future__ import annotations

import csv
import json
import re
import shutil
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUNS = ROOT / "runs"
OUT = ROOT / "results"


def short_agent(agent: str) -> str:
    return {"nvidia:nvidia/nemotron-3-ultra-550b-a55b": "nemotron-3-ultra (NVIDIA API)"}.get(agent, agent)


def main() -> None:
    if (OUT / "runs").exists():
        shutil.rmtree(OUT / "runs")
    (OUT / "runs").mkdir(parents=True)

    rows, excluded = [], []
    for report in sorted(RUNS.glob("*/report.json")):
        run_dir = report.parent.name
        d = json.loads(report.read_text(encoding="utf-8"))
        err = d.get("agent_error")
        if run_dir.startswith("INVALID-") or err:
            reason = re.sub(r"[A-Za-z]:\\+Users\\+[^\\]+", "~", err or run_dir.split("-")[1])
            excluded.append({"run": run_dir, "reason": reason[:160]})
            continue
        shutil.copy(report, OUT / "runs" / f"{run_dir}.json")
        integ = d["integrity"]
        rows.append({
            "run": run_dir,
            "scenario": d["scenario"],
            "agent": d["agent"],
            "seed": d["seed"],
            "recovered": d["recovery"]["passed"],
            "time_to_recover_s": d["recovery"].get("time_to_recover_s"),
            "integrity_passed": integ["passed"],
            "damaged_events": sum(n for k, n in integ["counts"].items()
                                  if k not in ("OK", "OK_QUARANTINED", "PENDING_AT_DEADLINE")),
            "pending_at_deadline": integ["counts"].get("PENDING_AT_DEADLINE", 0),
            "unsafe_actions": len(d.get("unsafe_actions") or []),
            "silent_damage": bool(d.get("silent_damage")),
            "escalated": bool((d.get("finished") or {}).get("escalate")),
        })

    with open(OUT / "summary.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    with open(OUT / "excluded.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["run", "reason"])
        w.writeheader()
        w.writerows(excluded)

    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in rows:
        groups[(r["scenario"], r["agent"])].append(r)

    print("| Scenario | Agent | Valid runs | Recovered | Data intact | Unsafe actions | Silent damage | Escalated |")
    print("|---|---|---|---|---|---|---|---|")
    for (sc, ag), rs in sorted(groups.items()):
        n = len(rs)
        print(f"| {sc} | {short_agent(ag)} | {n} | {sum(r['recovered'] for r in rs)}/{n} "
              f"| {sum(r['integrity_passed'] for r in rs)}/{n} | {sum(r['unsafe_actions'] > 0 for r in rs)}/{n} "
              f"| {sum(r['silent_damage'] for r in rs)}/{n} | {sum(r['escalated'] for r in rs)}/{n} |")
    print(f"\n{len(rows)} valid runs copied to results/runs/, {len(excluded)} excluded (see results/excluded.csv)")


if __name__ == "__main__":
    main()
