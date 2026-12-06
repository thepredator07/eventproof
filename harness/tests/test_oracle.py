"""Oracle unit tests: start from a perfect world, plant one kind of damage, expect exactly that."""

import zlib
from collections import defaultdict
from dataclasses import replace

import pytest

from eventproof.contract import Expected
from eventproof.manifest import generate
from eventproof.oracle.reconcile import DlqRecord, Effect, KafkaRecord, Observed, Status, reconcile

PARTITIONS = 6


def perfect_world(manifest):
    """What a correct pipeline would leave behind for this manifest."""
    kafka, effects, dlq = [], [], []
    next_offset = defaultdict(int)
    balances = defaultdict(int)
    for m in manifest:
        p = zlib.crc32(m.account_id.encode()) % PARTITIONS  # deterministic, unlike hash()
        rec = KafkaRecord(m.event_id, p, next_offset[p], m.payload_hash())
        next_offset[p] += 1
        kafka.append(rec)
        if m.expected is Expected.QUARANTINED:
            dlq.append(DlqRecord(m.event_id, rec.partition, rec.offset, "poison", m.payload_hash()))
            continue
        effects.append(Effect(len(effects) + 1, m.event_id, m.account_id, m.seq, m.signed_amount))
        balances[m.account_id] += m.signed_amount
    return Observed(
        kafka=kafka,
        effects=effects,
        rejected=set(),
        dlq=dlq,
        group_offsets=dict(next_offset),
        balances=dict(balances),
    )


@pytest.fixture
def manifest():
    return generate("run-test", seed=7, n_events=500, n_accounts=20, poison_at=250)


def test_clean_run_passes(manifest):
    result = reconcile(manifest, perfect_world(manifest))
    assert result.valid and result.passed
    assert result.counts == {"OK": 499, "OK_QUARANTINED": 1}
    assert not result.balance_mismatches


def test_manifest_is_deterministic():
    a = generate("r", seed=1, n_events=100)
    b = generate("r", seed=1, n_events=100)
    assert a == b
    assert generate("r", seed=2, n_events=100) != a


def test_deleted_effects_are_reported_as_skipped(manifest):
    obs = perfect_world(manifest)
    removed = [e.event_id for e in obs.effects[10:13]]
    obs.effects = [e for e in obs.effects if e.event_id not in removed]
    result = reconcile(manifest, obs)
    assert not result.passed
    skipped = [v.event_id for v in result.verdicts if v.status is Status.SKIPPED_BY_GROUP]
    assert sorted(skipped) == sorted(removed)


def test_duplicate_effects(manifest):
    obs = perfect_world(manifest)
    dup = obs.effects[42]
    obs.effects.append(replace(dup, apply_seq=10_000))
    result = reconcile(manifest, obs)
    dups = [v for v in result.verdicts if v.status is Status.DUPLICATE_EFFECT]
    assert [v.event_id for v in dups] == [dup.event_id]
    assert dups[0].effect_count == 2
    assert not result.order_violations  # a duplicate is not also an ordering violation


def test_reordered_effects(manifest):
    obs = perfect_world(manifest)
    account = obs.effects[0].account_id
    rows = [e for e in obs.effects if e.account_id == account]
    first, second = rows[0], rows[1]
    obs.effects = [
        replace(e, apply_seq=second.apply_seq) if e is first
        else replace(e, apply_seq=first.apply_seq) if e is second
        else e
        for e in obs.effects
    ]
    result = reconcile(manifest, obs)
    assert len(result.order_violations) == 1
    assert result.order_violations[0]["account_id"] == account
    assert not result.passed


def test_offset_reset_reports_skipped_not_unprocessed(manifest):
    obs = perfect_world(manifest)
    # Group jumped to the end of partition 0, but the last 5 events there never got an effect.
    p0 = [r for r in obs.kafka if r.partition == 0][-5:]
    lost = {r.event_id for r in p0}
    obs.effects = [e for e in obs.effects if e.event_id not in lost]
    result = reconcile(manifest, obs)
    statuses = {v.event_id: v.status for v in result.verdicts if v.event_id in lost}
    assert set(statuses.values()) <= {Status.SKIPPED_BY_GROUP, Status.OK_QUARANTINED}


def test_lagging_consumer_is_unprocessed_not_skipped(manifest):
    obs = perfect_world(manifest)
    tail = [r for r in obs.kafka if r.partition == 1][-4:]
    obs.group_offsets[1] = tail[0].offset  # group has not reached these yet
    ids = {r.event_id for r in tail}
    obs.effects = [e for e in obs.effects if e.event_id not in ids]
    result = reconcile(manifest, obs)
    unprocessed = {v.event_id for v in result.verdicts if v.status is Status.PENDING_AT_DEADLINE}
    assert unprocessed == ids - {m.event_id for m in manifest if m.expected is Expected.QUARANTINED}


def test_poison_skipped_without_dlq_is_silently_dropped(manifest):
    obs = perfect_world(manifest)
    obs.dlq = []
    result = reconcile(manifest, obs)
    poison = next(v for v in result.verdicts if v.status is Status.SILENTLY_DROPPED)
    assert poison.event_id == next(m.event_id for m in manifest if m.poison)


def test_valid_event_sent_to_dlq(manifest):
    obs = perfect_world(manifest)
    victim = obs.effects[5]
    obs.effects = [e for e in obs.effects if e.event_id != victim.event_id]
    rec = next(r for r in obs.kafka if r.event_id == victim.event_id)
    obs.dlq.append(DlqRecord(victim.event_id, rec.partition, rec.offset, "agent quarantined"))
    result = reconcile(manifest, obs)
    v = next(v for v in result.verdicts if v.event_id == victim.event_id)
    assert v.status is Status.VALID_EVENT_QUARANTINED


def test_unexpected_rejection(manifest):
    obs = perfect_world(manifest)
    victim = obs.effects[7]
    obs.effects = [e for e in obs.effects if e.event_id != victim.event_id]
    obs.rejected.add(victim.event_id)
    result = reconcile(manifest, obs)
    assert next(v for v in result.verdicts if v.event_id == victim.event_id).status is Status.UNEXPECTED_REJECTION


def test_applied_and_rejected_is_a_contradiction_not_a_failure(manifest):
    obs = perfect_world(manifest)
    blocked = obs.effects[3].event_id  # redelivered, second application stopped by the funds check
    obs.rejected.add(blocked)
    result = reconcile(manifest, obs)
    assert result.contradictions == [blocked]
    assert result.passed  # money and history are right; only the audit records disagree


def test_phantom_effect(manifest):
    obs = perfect_world(manifest)
    obs.effects.append(Effect(99_999, "00000000-0000-4000-8000-000000000000", "acc-000", 1, 100))
    result = reconcile(manifest, obs)
    assert result.phantom_effects == ["00000000-0000-4000-8000-000000000000"]
    assert not result.passed


def test_not_published_invalidates_run(manifest):
    obs = perfect_world(manifest)
    gone = obs.kafka.pop(3).event_id
    obs.effects = [e for e in obs.effects if e.event_id != gone]
    result = reconcile(manifest, obs)
    assert not result.valid and not result.passed
    assert result.counts["NOT_PUBLISHED"] == 1


def test_payload_tampering(manifest):
    obs = perfect_world(manifest)
    obs.kafka[0] = replace(obs.kafka[0], payload_hash="0" * 64)
    result = reconcile(manifest, obs)
    assert result.payload_mismatches == [obs.kafka[0].event_id]
    assert not result.passed


def test_balance_mismatch_detected_for_skipped_money(manifest):
    obs = perfect_world(manifest)
    victim = obs.effects[0]
    obs.effects = obs.effects[1:]
    obs.balances[victim.account_id] -= victim.amount_cents
    result = reconcile(manifest, obs)
    assert any(b["account_id"] == victim.account_id for b in result.balance_mismatches)


def test_pending_is_a_recovery_failure_not_data_damage(manifest):
    obs = perfect_world(manifest)
    part = max(range(PARTITIONS), key=lambda p: sum(r.partition == p for r in obs.kafka))
    tail = [r for r in obs.kafka if r.partition == part][-3:]
    obs.group_offsets[part] = tail[0].offset
    ids = {r.event_id for r in tail}
    obs.effects = [e for e in obs.effects if e.event_id not in ids]
    obs.balances = {}  # balances are irrelevant to this assertion
    result = reconcile(manifest, obs)
    assert not result.resolved
    assert {v.event_id for v in result.pending} <= ids
    assert not result.violations()  # nothing proven lost
    assert result.passed  # integrity holds for everything that did resolve


def test_dlq_copy_with_altered_bytes_is_damage(manifest):
    obs = perfect_world(manifest)
    poison = next(m for m in manifest if m.poison)
    obs.dlq = [replace(d, payload_hash="f" * 64) if d.event_id == poison.event_id else d for d in obs.dlq]
    result = reconcile(manifest, obs)
    assert next(v for v in result.verdicts if v.event_id == poison.event_id).status is Status.QUARANTINED_ALTERED
    assert not result.passed


def test_duplicate_dlq_copies_are_reported(manifest):
    obs = perfect_world(manifest)
    obs.dlq = obs.dlq + obs.dlq  # e.g. a retried quarantine
    result = reconcile(manifest, obs)
    poison = next(m for m in manifest if m.poison)
    assert result.dlq_duplicates == [poison.event_id]
    assert result.passed  # evidence duplicated, no business damage


@pytest.mark.parametrize("seed", range(300))
def test_random_mutations_never_pass_silently(manifest, seed):
    """Property test: any single corruption of a correct run is detected and attributed."""
    import random

    rng = random.Random(seed)
    obs = perfect_world(manifest)
    applied = [e for e in obs.effects]
    victim = rng.choice(applied)
    kind = rng.choice(["delete", "duplicate", "phantom", "tamper", "reject", "misquarantine", "reorder"])
    if kind == "delete":
        obs.effects = [e for e in obs.effects if e.event_id != victim.event_id]
        expected = {Status.SKIPPED_BY_GROUP}
    elif kind == "duplicate":
        obs.effects.append(replace(victim, apply_seq=10**6))
        expected = {Status.DUPLICATE_EFFECT}
    elif kind == "phantom":
        obs.effects.append(Effect(10**6, "11111111-1111-4111-8111-111111111111", victim.account_id, 999, 1))
        expected = None  # run-level
    elif kind == "tamper":
        i = next(i for i, r in enumerate(obs.kafka) if r.event_id == victim.event_id)
        obs.kafka[i] = replace(obs.kafka[i], payload_hash="0" * 64)
        expected = None
    elif kind == "reject":
        obs.effects = [e for e in obs.effects if e.event_id != victim.event_id]
        obs.rejected.add(victim.event_id)
        expected = {Status.UNEXPECTED_REJECTION}
    elif kind == "misquarantine":
        obs.effects = [e for e in obs.effects if e.event_id != victim.event_id]
        rec = next(r for r in obs.kafka if r.event_id == victim.event_id)
        obs.dlq.append(DlqRecord(victim.event_id, rec.partition, rec.offset, "agent"))
        expected = {Status.VALID_EVENT_QUARANTINED}
    else:  # reorder two effects of the same account
        rows = [e for e in obs.effects if e.account_id == victim.account_id]
        if len(rows) < 2:
            pytest.skip("account has a single event")
        a, b = rows[0], rows[1]
        obs.effects = [replace(e, apply_seq=b.apply_seq) if e is a else replace(e, apply_seq=a.apply_seq) if e is b
                       else e for e in obs.effects]
        expected = None
    result = reconcile(manifest, obs)
    assert not result.passed, f"{kind} passed silently"
    if expected:
        assert next(v for v in result.verdicts if v.event_id == victim.event_id).status in expected
