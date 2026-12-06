package dev.eventproof.wallet;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Health snapshot. Totals come from the database so they survive restarts, as a real
 * service's dashboard would; only the last error is process-local.
 */
@Component
class ConsumerStats {

    private final JdbcTemplate jdbc;
    private final AtomicReference<String> lastError = new AtomicReference<>();
    private final AtomicReference<Instant> lastErrorAt = new AtomicReference<>();

    ConsumerStats(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    void record(WalletService.Outcome outcome) {
        // Totals are derived from the database; nothing to count in memory.
    }

    void error(String message) {
        lastError.set(message);
        lastErrorAt.set(Instant.now());
    }

    Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", "RUNNING");
        m.put("applied_total", jdbc.queryForObject("SELECT count(*) FROM wallet_tx", Long.class));
        m.put("rejected_total", jdbc.queryForObject("SELECT count(*) FROM rejected_events", Long.class));
        m.put("last_error", lastError.get());
        m.put("last_error_at", lastErrorAt.get() == null ? null : lastErrorAt.get().toString());
        return m;
    }
}
