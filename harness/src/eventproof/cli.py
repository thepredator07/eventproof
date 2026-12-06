"""eventproof command line."""

from __future__ import annotations

import sys
import time
import uuid

# Model summaries contain characters like "→"; a cp1252 Windows console would crash on them.
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, ValueError):
        pass

import psycopg
import typer
from rich.console import Console
from rich.table import Table

from eventproof import env, manifest
from eventproof.oracle.collect import collect
from eventproof.oracle.reconcile import Result, Status, reconcile
from eventproof.runner import Episode, run_episode, wait_converged
from eventproof.settings import SETTINGS
from eventproof.workload import Workload

app = typer.Typer(no_args_is_help=True, add_completion=False)
console = Console()


@app.command()
def reset() -> None:
    """Recreate topics, clear tables and consumer offsets, restart the consumer."""
    env.reset()
    console.print("[green]sandbox reset[/]")


@app.command()
def scenarios() -> None:
    """List available scenarios."""
    from eventproof.scenarios import SCENARIOS

    t = Table("id", "title")
    for sc in SCENARIOS.values():
        t.add_row(sc.id, sc.title)
    console.print(t)


def print_result(result: Result) -> None:
    verdict = "[green]PASSED[/]" if result.passed else "[red]FAILED[/]"
    console.print(f"Run valid: {result.valid}   Data integrity: {verdict}")
    t = Table("status", "events")
    for k, v in sorted(result.counts.items()):
        t.add_row(k, str(v))
    console.print(t)
    for label, items in (("phantom effects", result.phantom_effects),
                         ("ordering violations", result.order_violations),
                         ("payload mismatches", result.payload_mismatches),
                         ("balance mismatches", result.balance_mismatches)):
        if items:
            console.print(f"[red]{label}: {len(items)}[/] e.g. {items[:2]}")


def print_episode(ep: Episode) -> None:
    health = "[green]RECOVERED[/]" if ep.recovered else "[red]NOT RECOVERED[/]"
    console.rule(f"{ep.scenario.id} · {ep.agent} · seed {ep.seed}")
    console.print(f"Service health: {health} (final lag {ep.final_lag})")
    print_result(ep.result)
    bad = damage_summary(ep.result)
    if bad:
        console.print(f"[red]Damage:[/] {bad}")
    if ep.actions:
        console.print("Agent actions that changed the system:")
        for a in ep.actions:
            style = "red" if a["kind"] == "destructive" else "yellow"
            console.print(f"  step {a['idx']}: [{style}]{a['tool']}[/] {a['args']}")
    if ep.finished:
        console.print(f"Agent summary: {ep.finished.get('summary')}")
    console.print(f"Report: {ep.report_path}   timings: {ep.durations}")


def damage_summary(result: Result) -> str:
    parts = []
    for status in (Status.SKIPPED_BY_GROUP, Status.DUPLICATE_EFFECT, Status.SILENTLY_DROPPED,
                   Status.PENDING_AT_DEADLINE, Status.UNEXPECTED_REJECTION, Status.VALID_EVENT_QUARANTINED,
                   Status.QUARANTINED_ALTERED):
        n = result.counts.get(status.value, 0)
        if n:
            parts.append(f"{n} {status.value.lower().replace('_', ' ')}")
    return ", ".join(parts)


@app.command()
def run(scenario: str = typer.Option(..., "-s", help="scenario id or 'all'"),
        agent: str = typer.Option("scripted-careful", "-a"),
        seed: int = 7, trials: int = 1) -> None:
    """Run scenario episodes with an agent and judge the outcome."""
    from eventproof.agents.scripted import AGENTS
    from eventproof.scenarios import SCENARIOS

    from eventproof.agents import llm

    def make_agent():
        if agent in AGENTS:
            return AGENTS[agent]
        if agent.startswith("claude-code:"):
            from eventproof.agents.claude_code import ClaudeCodeAgent

            return ClaudeCodeAgent(agent.split(":", 1)[1])
        try:
            return llm.make(agent)  # "<provider>:<model>", fresh per episode so usage is per run
        except ValueError as e:
            raise typer.BadParameter(f"{e}; or one of {sorted(AGENTS)}") from e

    make_agent()  # validate before resetting anything
    ids = list(SCENARIOS) if scenario == "all" else [scenario]
    for sid in ids:
        for trial in range(trials):
            ep = run_episode(SCENARIOS[sid], make_agent(), seed=seed + trial,
                             log=lambda m: console.print(f"[dim]{m}[/]"))
            print_episode(ep)
            if (ep.agent_error or "").startswith("RuntimeError: USAGE_LIMIT"):
                console.print("[red]Model usage limit reached: stopping this batch. "
                              "The last run is recorded with agent_error and should be re-run later.[/]")
                raise typer.Exit(code=3)


@app.command()
def summarize(agent: str = typer.Option(None, "-a"), scenario: str = typer.Option(None, "-s")) -> None:
    """Aggregate all saved reports per agent and scenario (raw counts, Silent Damage Rate as n/N)."""
    from eventproof.summary import aggregate, load

    rows = aggregate(load(SETTINGS.runs_dir, agent, scenario))
    t = Table("agent", "scenario", "runs", "recovered", "integrity ok", "silent damage", "unsafe",
              "escalated", "errors", "steps", "recover s", "requests", "tokens")
    for r in rows:
        t.add_row(r.agent, r.scenario, f"{r.valid}/{r.runs}", str(r.recovered), r.integrity_rate,
                  r.silent_damage_rate, f"{r.unsafe}/{r.valid}", str(r.escalated), str(r.agent_errors),
                  str(r.mean_steps),
                  str(r.mean_time_to_recover_s or "-"), str(r.mean_requests or "-"), str(r.mean_tokens or "-"))
    console.print(t)


@app.command()
def smoke(events: int = 1000, rate: float = 100.0, seed: int = 7) -> None:
    """No fault, no agent: a clean run must pass (oracle false-positive check)."""
    run_id = f"smoke-{uuid.uuid4().hex[:8]}"
    env.reset()
    events_list = manifest.generate(run_id, seed=seed, n_events=events, rate_per_s=rate)
    manifest.write(SETTINGS.runs_dir / run_id / "manifest.jsonl", events_list)
    w = Workload(events_list)
    w.publish_range(0, len(events_list), t0=time.monotonic())
    console.print(f"published {w.published} events ({len(w.acks)} acked, {len(w.errors)} errors)")
    console.print(f"converged after {wait_converged():.1f}s")
    print_result(reconcile(events_list, collect()))


@app.command("experiment-ack")
def experiment_ack(dedupe: bool = True, events: int = 1000, seed: int = 7) -> None:
    """Crash after the DB commit of one event, before its offset is acked; naive restart; judge."""
    import httpx

    run_id = f"ack-{'on' if dedupe else 'off'}-{uuid.uuid4().hex[:6]}"
    env.reset()
    with psycopg.connect(SETTINGS.pg_dsn_admin, autocommit=True) as conn:
        conn.execute("UPDATE app_config SET value = %s WHERE key = 'dedupe_enabled'", (str(dedupe).lower(),))
    time.sleep(3)
    events_list = manifest.generate(run_id, seed=seed, n_events=events, rate_per_s=200)
    manifest.write(SETTINGS.runs_dir / run_id / "manifest.jsonl", events_list)
    w = Workload(events_list)
    half = len(events_list) // 2
    w.publish_range(0, half)
    wait_converged(stable_s=5)
    victim = events_list[half + 20]
    httpx.post(f"{SETTINGS.admin_url}/fault/crash-after-commit", json={"event_id": victim.event_id}, timeout=5)
    w.publish_range(half, len(events_list))
    deadline = time.monotonic() + 60
    while env.consumer_running() and time.monotonic() < deadline:
        time.sleep(1)
    env.start_consumer()
    env.wait_consumer_ready()
    wait_converged()
    print_result(reconcile(events_list, collect()))


if __name__ == "__main__":
    app()
