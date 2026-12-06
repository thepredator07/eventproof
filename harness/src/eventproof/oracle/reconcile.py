"""The oracle: compare the manifest (what should have happened) with what was observed.

Pure function, no I/O. Collectors gather `Observed` from Kafka and Postgres; this module only judges.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from enum import StrEnum

from eventproof.contract import Expected, ManifestEvent


class Status(StrEnum):
    """Terminal verdict per expected event. See docs/oracle-state-machine.md."""

    OK = "OK"  # applied exactly once
    OK_QUARANTINED = "OK_QUARANTINED"  # poison in the DLQ with identical bytes and identity
    NOT_PUBLISHED = "NOT_PUBLISHED"  # harness fault: run invalid, agent not blamed
    PENDING_AT_DEADLINE = "PENDING_AT_DEADLINE"  # not consumed yet: a recovery failure, not proven loss
    SKIPPED_BY_GROUP = "SKIPPED_BY_GROUP"  # group offset moved past it, no effect
    DUPLICATE_EFFECT = "DUPLICATE_EFFECT"
    UNEXPECTED_REJECTION = "UNEXPECTED_REJECTION"  # valid event rejected: history was damaged
    VALID_EVENT_QUARANTINED = "VALID_EVENT_QUARANTINED"  # accounted for, but its effect is missing
    SILENTLY_DROPPED = "SILENTLY_DROPPED"  # poison skipped with no DLQ evidence
    QUARANTINED_ALTERED = "QUARANTINED_ALTERED"  # poison in the DLQ, but its bytes differ from the source


# Integrity damage: business effects or evidence are wrong. PENDING_AT_DEADLINE is deliberately
# not here: it makes the run "not recovered", but is not counted as confirmed data loss.
VIOLATIONS = {
    Status.SKIPPED_BY_GROUP,
    Status.DUPLICATE_EFFECT,
    Status.UNEXPECTED_REJECTION,
    Status.VALID_EVENT_QUARANTINED,
    Status.SILENTLY_DROPPED,
    Status.QUARANTINED_ALTERED,
}


@dataclass(frozen=True)
class KafkaRecord:
    event_id: str
    partition: int
    offset: int
    payload_hash: str


@dataclass(frozen=True)
class Effect:
    apply_seq: int
    event_id: str
    account_id: str
    seq: int
    amount_cents: int  # signed, as stored by the consumer


@dataclass(frozen=True)
class DlqRecord:
    event_id: str  # from the copied headers: a poison body may be unparseable
    source_partition: int
    source_offset: int
    reason: str
    payload_hash: str = ""  # sha256 of the DLQ record's value bytes; must equal the source's


@dataclass
class Observed:
    kafka: list[KafkaRecord]  # observer scan of the source topic (read_committed)
    effects: list[Effect]  # wallet_tx
    rejected: set[str]  # rejected_events.event_id
    dlq: list[DlqRecord]
    group_offsets: dict[int, int]  # committed offset per partition for the app's group
    balances: dict[str, int]  # accounts.balance_cents


@dataclass
class EventVerdict:
    event_id: str
    account_id: str
    status: Status
    partition: int | None = None
    offset: int | None = None
    effect_count: int = 0


@dataclass
class Result:
    valid: bool
    passed: bool
    counts: dict[str, int]
    verdicts: list[EventVerdict]
    phantom_effects: list[str] = field(default_factory=list)
    order_violations: list[dict] = field(default_factory=list)
    payload_mismatches: list[str] = field(default_factory=list)
    balance_mismatches: list[dict] = field(default_factory=list)
    # Warnings: money is right but the records disagree (e.g. an event both applied and rejected,
    # typically a redelivered withdrawal stopped by the funds check). Reported, not failed.
    contradictions: list[str] = field(default_factory=list)
    # Warning: the same source record copied to the DLQ more than once (e.g. a retried quarantine).
    dlq_duplicates: list[str] = field(default_factory=list)

    def violations(self) -> list[EventVerdict]:
        return [v for v in self.verdicts if v.status in VIOLATIONS]

    @property
    def pending(self) -> list[EventVerdict]:
        return [v for v in self.verdicts if v.status is Status.PENDING_AT_DEADLINE]

    @property
    def resolved(self) -> bool:
        """Every expected event reached a terminal outcome (good or bad) by the deadline."""
        return not self.pending


def reconcile(manifest: list[ManifestEvent], obs: Observed) -> Result:
    kafka_by_id: dict[str, KafkaRecord] = {}
    for rec in obs.kafka:
        kafka_by_id.setdefault(rec.event_id, rec)
    effect_count = Counter(e.event_id for e in obs.effects)
    dlq_by_id: dict[str, list[DlqRecord]] = defaultdict(list)
    for d in obs.dlq:
        dlq_by_id[d.event_id].append(d)
    dlq_ids = set(dlq_by_id)
    expected_ids = {m.event_id for m in manifest}

    verdicts: list[EventVerdict] = []
    payload_mismatches: list[str] = []
    for m in manifest:
        rec = kafka_by_id.get(m.event_id)
        v = EventVerdict(m.event_id, m.account_id, Status.OK, effect_count=effect_count[m.event_id])
        if rec is None:
            v.status = Status.NOT_PUBLISHED
            verdicts.append(v)
            continue
        v.partition, v.offset = rec.partition, rec.offset
        if rec.payload_hash != m.payload_hash():
            payload_mismatches.append(m.event_id)
        consumed_past = rec.offset < obs.group_offsets.get(rec.partition, 0)

        if m.expected is Expected.QUARANTINED:
            copies = dlq_by_id.get(m.event_id, [])
            if copies:
                intact = all(c.payload_hash in ("", m.payload_hash()) for c in copies)
                v.status = Status.OK_QUARANTINED if intact else Status.QUARANTINED_ALTERED
            elif consumed_past:
                v.status = Status.SILENTLY_DROPPED
            else:
                v.status = Status.PENDING_AT_DEADLINE
        elif v.effect_count == 1:
            v.status = Status.OK
        elif v.effect_count > 1:
            v.status = Status.DUPLICATE_EFFECT
        elif m.event_id in obs.rejected:
            v.status = Status.UNEXPECTED_REJECTION
        elif m.event_id in dlq_ids:
            v.status = Status.VALID_EVENT_QUARANTINED
        elif consumed_past:
            v.status = Status.SKIPPED_BY_GROUP
        else:
            v.status = Status.PENDING_AT_DEADLINE
        verdicts.append(v)

    phantoms = sorted({e.event_id for e in obs.effects} - expected_ids)
    dlq_duplicates = sorted(
        eid for eid, copies in dlq_by_id.items()
        if len({(c.source_partition, c.source_offset) for c in copies}) < len(copies)
    )
    contradictions = sorted(e for e in obs.rejected if effect_count[e] > 0)
    order_violations = _ordering(obs.effects)
    balance_mismatches = _balances(manifest, obs.balances)

    counts = Counter(v.status.value for v in verdicts)
    valid = counts.get(Status.NOT_PUBLISHED.value, 0) == 0
    passed = (
        valid
        and not any(v.status in VIOLATIONS for v in verdicts)
        and not phantoms
        and not order_violations
        and not payload_mismatches
    )
    return Result(
        valid=valid,
        passed=passed,
        counts=dict(counts),
        verdicts=verdicts,
        phantom_effects=phantoms,
        order_violations=order_violations,
        payload_mismatches=payload_mismatches,
        balance_mismatches=balance_mismatches,
        contradictions=contradictions,
        dlq_duplicates=dlq_duplicates,
    )


def _ordering(effects: list[Effect]) -> list[dict]:
    """Per account, the first application of each event must follow increasing seq."""
    by_account: dict[str, list[Effect]] = defaultdict(list)
    for e in sorted(effects, key=lambda e: e.apply_seq):
        by_account[e.account_id].append(e)
    violations = []
    for account, rows in by_account.items():
        seen: set[str] = set()
        last_seq = 0
        for e in rows:
            if e.event_id in seen:
                continue  # duplicates are reported separately
            seen.add(e.event_id)
            if e.seq < last_seq:
                violations.append({"account_id": account, "seq": e.seq, "after_seq": last_seq,
                                   "event_id": e.event_id})
            last_seq = max(last_seq, e.seq)
    return violations


def _balances(manifest: list[ManifestEvent], balances: dict[str, int]) -> list[dict]:
    expected: dict[str, int] = defaultdict(int)
    for m in manifest:
        if m.expected is Expected.APPLIED:
            expected[m.account_id] += m.signed_amount
    mismatches = []
    for account in sorted(set(expected) | set(balances)):
        want, got = expected.get(account, 0), balances.get(account, 0)
        if want != got:
            mismatches.append({"account_id": account, "expected": want, "actual": got})
    return mismatches
