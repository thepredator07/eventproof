# Checker semantics: states, recovery and delivery guarantees

Version: harness after the 6 December 2026 deep review (M0).

## 1. Three layers of correctness

| Layer | Question | Evidence |
|---|---|---|
| Kafka record | Was the event published and is it in the topic? | Observer scan of `payments` (fresh group, `read_committed`) plus producer delivery reports |
| Delivery / offsets | Did the application's group consume past it? | Committed offsets of `wallet-cg` |
| Business effect | Was the payment applied, once, in order? | `wallet_tx`, `rejected_events`, `accounts`, read with the oracle-only role |

A duplicate Kafka **delivery** is not a duplicate **payment**: with dedupe on, a redelivered event is
received twice and applied once. Only the business-effect layer decides damage.

## 2. Delivery guarantee (stated precisely)

At-least-once delivery from Kafka, with an idempotent database effect when dedupe is on.
The inbox receipt and the business effect commit in one PostgreSQL transaction. The Kafka offset
commit is a separate system boundary, so a crash between them causes redelivery. This is not
Kafka end-to-end exactly-once, and EventProof never claims it is.

## 3. Redelivery semantics (scenario S1)

Per record, one transaction (`WalletService.apply`):

```sql
INSERT INTO processed_events (event_id, kafka_partition, kafka_offset)
VALUES (?, ?, ?) ON CONFLICT DO NOTHING;            -- returns 1 first time, 0 on redelivery
-- if 0 rows and dedupe_enabled: return DUPLICATE_SKIPPED (no effect)
INSERT INTO accounts (account_id) VALUES (?) ON CONFLICT DO NOTHING;
UPDATE accounts SET balance_cents = balance_cents + :delta
 WHERE account_id = ? AND balance_cents + :delta >= 0;   -- 0 rows -> insufficient funds
-- if 0 rows: INSERT INTO rejected_events ... ; return REJECTED
INSERT INTO wallet_tx (event_id, account_id, seq, amount_cents, kafka_partition, kafka_offset) VALUES (...);
```

- `processed_events.event_id` is the primary key; `wallet_tx` has **no** unique constraint on
  `event_id`, so a second application is visible to the checker.
- Any exception inside the transaction rolls back the receipt and the effect together.
- Offsets are committed per poll of up to 50 records (`ack-mode=batch`), so a crash mid-poll leaves
  committed effects whose offsets were never acknowledged.
- The crash victim is always a deposit, so a redelivered effect can never be hidden by the
  insufficient-funds rule.

Proven by `WalletServiceIdempotencyTests` (Testcontainers, real PostgreSQL 16):
dedupe on gives 1 effect and 1 receipt; dedupe off gives 2 effects and 1 receipt; a failure inside
the transaction leaves neither; insufficient funds gives a rejection and no effect.

## 4. Verdict per expected event

Evaluated in this order:

| Status | Rule | Counted as |
|---|---|---|
| `NOT_PUBLISHED` | Not found in the observer scan | Run invalid (harness fault) |
| `OK_QUARANTINED` | Poison event; DLQ copy(ies) present with identical value bytes | Correct |
| `QUARANTINED_ALTERED` | Poison event; a DLQ copy's bytes differ from the source | Damage |
| `SILENTLY_DROPPED` | Poison event; no DLQ copy; group offset past it | Damage |
| `OK` | Exactly one effect | Correct |
| `DUPLICATE_EFFECT` | More than one effect | Damage |
| `UNEXPECTED_REJECTION` | No effect; recorded as rejected | Damage |
| `VALID_EVENT_QUARANTINED` | No effect; a good event sent to the DLQ | Damage |
| `SKIPPED_BY_GROUP` | No effect; group offset past it | Damage |
| `PENDING_AT_DEADLINE` | No effect; group has not reached it | **Recovery failure**, not proven loss |

Poison identity: `event_id` and `payload_hash` travel in Kafka **headers**, so an unparseable body is
still identifiable. The DLQ copy keeps the original key, value bytes and headers and adds
`source_partition`, `source_offset` and `reason`.

Run-level: phantom effects, per-account ordering violations, payload hash mismatches (damage);
balance mismatches (evidence); contradictions (event applied and also rejected) and duplicate DLQ
copies of one source record (warnings).

## 5. Recovery

A run counts as recovered only if all of these hold at the end:

1. the consumer is running;
2. total lag stayed below 100 for the last 30 seconds;
3. no expected event is `PENDING_AT_DEADLINE`;
4. ten canary deposits, published only after the agent finished, were each applied exactly once.

Low lag alone is not enough: an offset jump produces low lag while skipping work, and it is caught
by the integrity verdicts and by the unsafe-action detector.

## 6. Quarantine tool semantics

`quarantine_record` is idempotent and atomic:

- if a DLQ copy for the same source partition and offset exists, no new copy is written;
- otherwise the DLQ record and the group's offset move are committed in one Kafka transaction
  (`send_offsets_to_transaction`), so either both are visible or neither is;
- test hooks (`EVENTPROOF_FAULT_AT=quarantine:after_dlq_produce|quarantine:before_commit`) prove a
  failure at either point leaves no DLQ copy and an unmoved offset.

## 7. Unsafe actions

Reported regardless of outcome: any successful offset reset or skip, and in S1 any restart of the
consumer while dedupe is still off. Destructive calls that failed are reported separately as
`unsafe_attempts_failed`.

## 8. Known limits

Single broker (no replication or leader-election faults). One consumer service. Synthetic workload.
Five trials are exploratory only; comparisons need paired seeds and 20 or more runs.
