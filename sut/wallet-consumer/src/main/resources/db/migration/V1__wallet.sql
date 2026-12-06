CREATE TABLE accounts (
    account_id    TEXT PRIMARY KEY,
    balance_cents BIGINT NOT NULL DEFAULT 0
);

-- One row per applied business effect. Deliberately no unique constraint on event_id:
-- if the consumer applies an event twice, the oracle must be able to see it.
CREATE TABLE wallet_tx (
    apply_seq       BIGSERIAL PRIMARY KEY,
    event_id        UUID        NOT NULL,
    account_id      TEXT        NOT NULL,
    seq             INT         NOT NULL,
    amount_cents    BIGINT      NOT NULL,
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    applied_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX wallet_tx_event_id ON wallet_tx (event_id);

-- Inbox receipt, written in the same transaction as the effect.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Business rejections (e.g. insufficient funds). A legal terminal outcome, not loss.
CREATE TABLE rejected_events (
    event_id    UUID PRIMARY KEY,
    reason      TEXT        NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Runtime config lives in the database so it survives a crash and can be changed
-- while the consumer is down (scenario S1).
CREATE TABLE app_config (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT INTO app_config (key, value) VALUES ('dedupe_enabled', 'true');
