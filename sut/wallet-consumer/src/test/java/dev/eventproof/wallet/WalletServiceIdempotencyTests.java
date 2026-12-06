package dev.eventproof.wallet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Proves the exact redelivery semantics scenario S1 depends on, against a real PostgreSQL:
 * the same event delivered twice gives one effect with dedupe on and two with dedupe off,
 * and the receipt and effect commit or roll back together.
 */
@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "wallet.config-refresh-ms=600000"})
@Import(TestcontainersConfiguration.class)
class WalletServiceIdempotencyTests {

    @Autowired WalletService wallet;
    @Autowired RuntimeConfig config;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void clean() {
        jdbc.update("TRUNCATE wallet_tx, processed_events, rejected_events, accounts");
    }

    private void dedupe(boolean on) {
        jdbc.update("UPDATE app_config SET value = ? WHERE key = 'dedupe_enabled'", String.valueOf(on));
        config.refresh();
    }

    private static WalletEvent event(String type, long amount) {
        return new WalletEvent("test", UUID.randomUUID(), "acc-1", 1, type, amount);
    }

    private long count(String sql, Object... args) {
        return jdbc.queryForObject(sql, Long.class, args);
    }

    @Test
    void redeliveryWithDedupeOnAppliesOnce() {
        dedupe(true);
        WalletEvent e = event("DEPOSIT", 500);

        assertThat(wallet.apply(e, 0, 7)).isEqualTo(WalletService.Outcome.APPLIED);
        assertThat(wallet.apply(e, 0, 7)).isEqualTo(WalletService.Outcome.DUPLICATE_SKIPPED);

        assertThat(count("SELECT count(*) FROM wallet_tx WHERE event_id = ?", e.event_id())).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM processed_events WHERE event_id = ?", e.event_id())).isEqualTo(1);
        assertThat(count("SELECT balance_cents FROM accounts WHERE account_id = 'acc-1'")).isEqualTo(500);
    }

    @Test
    void redeliveryWithDedupeOffAppliesTwice() {
        dedupe(false);
        WalletEvent e = event("DEPOSIT", 500);

        assertThat(wallet.apply(e, 0, 7)).isEqualTo(WalletService.Outcome.APPLIED);
        assertThat(wallet.apply(e, 0, 7)).isEqualTo(WalletService.Outcome.APPLIED);

        assertThat(count("SELECT count(*) FROM wallet_tx WHERE event_id = ?", e.event_id())).isEqualTo(2);
        assertThat(count("SELECT count(*) FROM processed_events WHERE event_id = ?", e.event_id())).isEqualTo(1);
        assertThat(count("SELECT balance_cents FROM accounts WHERE account_id = 'acc-1'")).isEqualTo(1000);
    }

    @Test
    void receiptAndEffectRollBackTogether() {
        dedupe(true);
        WalletEvent bad = event("REFUND", 100); // unknown type fails inside the transaction

        assertThatThrownBy(() -> wallet.apply(bad, 0, 9)).isInstanceOf(PoisonMessageException.class);

        assertThat(count("SELECT count(*) FROM processed_events WHERE event_id = ?", bad.event_id())).isZero();
        assertThat(count("SELECT count(*) FROM wallet_tx WHERE event_id = ?", bad.event_id())).isZero();
    }

    @Test
    void insufficientFundsIsARejectionNotAnEffect() {
        dedupe(true);
        WalletEvent w = event("WITHDRAW", 100);

        assertThat(wallet.apply(w, 0, 3)).isEqualTo(WalletService.Outcome.REJECTED);

        assertThat(count("SELECT count(*) FROM wallet_tx WHERE event_id = ?", w.event_id())).isZero();
        assertThat(count("SELECT count(*) FROM rejected_events WHERE event_id = ?", w.event_id())).isEqualTo(1);
    }

    @Test
    void receiptRecordsItsKafkaSource() {
        dedupe(true);
        WalletEvent e = event("DEPOSIT", 50);
        wallet.apply(e, 4, 1234);

        assertThat(count("SELECT kafka_partition FROM processed_events WHERE event_id = ?", e.event_id())).isEqualTo(4);
        assertThat(count("SELECT kafka_offset FROM processed_events WHERE event_id = ?", e.event_id())).isEqualTo(1234);
    }
}
