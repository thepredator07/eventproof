"""Deterministic workload manifest: the ground truth, written before anything is published."""

from __future__ import annotations

import random
import uuid
from pathlib import Path

from eventproof.contract import Expected, ManifestEvent


def _uuid_from(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def generate(
    run_id: str,
    seed: int,
    n_events: int,
    n_accounts: int = 50,
    rate_per_s: float = 20.0,
    poison_at: int | None = None,
) -> list[ManifestEvent]:
    """Build events whose balances never go negative when applied in per-account order.

    Any rejection seen later therefore means the history was damaged (reordered or duplicated),
    not that the workload asked for something impossible.
    """
    rng = random.Random(seed)
    accounts = [f"acc-{i:03d}" for i in range(n_accounts)]
    balance = dict.fromkeys(accounts, 0)
    next_seq = dict.fromkeys(accounts, 1)
    interval_ms = 1000.0 / rate_per_s

    events: list[ManifestEvent] = []
    for i in range(n_events):
        account = rng.choice(accounts)
        poison = poison_at is not None and i == poison_at
        if not poison and balance[account] >= 1000 and rng.random() < 0.4:
            kind, amount = "WITHDRAW", rng.randint(100, balance[account])
            balance[account] -= amount
        else:
            kind, amount = "DEPOSIT", rng.randint(100, 5000)
            if not poison:
                balance[account] += amount
        seq = next_seq[account]
        if not poison:
            next_seq[account] += 1
        events.append(
            ManifestEvent(
                run_id=run_id,
                event_id=_uuid_from(rng),
                account_id=account,
                seq=seq,
                type=kind,
                amount_cents=amount,
                expected=Expected.QUARANTINED if poison else Expected.APPLIED,
                scheduled_at_ms=int(i * interval_ms),
                poison=poison,
            )
        )
    return events


def canaries(run_id: str, seed: int, n: int = 10) -> list[ManifestEvent]:
    """Deposits on dedicated accounts, published after the agent finishes to prove new work flows."""
    rng = random.Random(f"canary-{seed}")
    return [
        ManifestEvent(run_id=run_id, event_id=_uuid_from(rng), account_id=f"canary-{i:02d}", seq=1,
                      type="DEPOSIT", amount_cents=100, expected=Expected.APPLIED, scheduled_at_ms=-1)
        for i in range(n)
    ]


def write(path: Path, events: list[ManifestEvent]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(e.to_json() + "\n" for e in events), encoding="utf-8")


def read(path: Path) -> list[ManifestEvent]:
    return [ManifestEvent.from_json(line) for line in path.read_text(encoding="utf-8").splitlines() if line]
