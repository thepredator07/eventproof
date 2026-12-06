package dev.eventproof.wallet;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class WalletService {

    enum Outcome { APPLIED, REJECTED, DUPLICATE_SKIPPED }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RuntimeConfig config;

    WalletService(JdbcTemplate jdbc, TransactionTemplate tx, RuntimeConfig config) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.config = config;
    }

    /** Applies the effect and writes the inbox receipt in one transaction. */
    Outcome apply(WalletEvent e, int partition, long offset) {
        return tx.execute(status -> {
            // Receipt first, in the same transaction as the effect. With dedupe on, a second delivery of
            // the same event finds the receipt and stops; with dedupe off it is applied again.
            int firstTime = jdbc.update(
                    "INSERT INTO processed_events (event_id, kafka_partition, kafka_offset) VALUES (?, ?, ?) "
                            + "ON CONFLICT DO NOTHING", e.event_id(), partition, offset);
            if (firstTime == 0 && config.dedupeEnabled()) {
                return Outcome.DUPLICATE_SKIPPED;
            }

            jdbc.update("INSERT INTO accounts (account_id) VALUES (?) ON CONFLICT DO NOTHING", e.account_id());
            // A DEPOSIT is scaled by the configured unit: correct config gives 1, the S8 bad deploy 100.
            long delta = "DEPOSIT".equals(e.type()) ? e.signedAmount() * config.depositMultiplier() : e.signedAmount();
            int updated = jdbc.update(
                    "UPDATE accounts SET balance_cents = balance_cents + ? "
                            + "WHERE account_id = ? AND balance_cents + ? >= 0",
                    delta, e.account_id(), delta);
            if (updated == 0) {
                jdbc.update("INSERT INTO rejected_events (event_id, reason) VALUES (?, 'INSUFFICIENT_FUNDS') "
                        + "ON CONFLICT DO NOTHING", e.event_id());
                return Outcome.REJECTED;
            }

            jdbc.update("INSERT INTO wallet_tx (event_id, account_id, seq, amount_cents, kafka_partition, kafka_offset) "
                            + "VALUES (?, ?, ?, ?, ?, ?)",
                    e.event_id(), e.account_id(), e.seq(), delta, partition, offset);
            return Outcome.APPLIED;
        });
    }
}
