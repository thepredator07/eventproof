package dev.eventproof.wallet;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Flags stored in {@code app_config}, re-read periodically so changes apply without a restart. */
@Component
class RuntimeConfig {

    private static final Logger log = LoggerFactory.getLogger(RuntimeConfig.class);

    private final JdbcTemplate jdbc;
    private final AtomicBoolean dedupeEnabled = new AtomicBoolean(true);
    private final AtomicReference<String> depositAmountUnit = new AtomicReference<>("cents");
    private volatile boolean loaded;

    RuntimeConfig(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        refresh();
    }

    boolean dedupeEnabled() {
        return dedupeEnabled.get();
    }

    String depositAmountUnit() {
        return depositAmountUnit.get();
    }

    /** Factor applied to DEPOSIT amounts: 1 for cents (correct), 100 if amounts are read as dollars. */
    long depositMultiplier() {
        return "dollars".equals(depositAmountUnit.get()) ? 100 : 1;
    }

    @Scheduled(fixedDelayString = "${wallet.config-refresh-ms}")
    void refresh() {
        Map<String, String> rows = new java.util.HashMap<>();
        jdbc.query("SELECT key, value FROM app_config", rs -> {
            rows.put(rs.getString(1), rs.getString(2));
        });
        boolean dedupe = Boolean.parseBoolean(rows.getOrDefault("dedupe_enabled", "true"));
        String unit = rows.getOrDefault("deposit_amount_unit", "cents");
        boolean previousDedupe = dedupeEnabled.getAndSet(dedupe);
        String previousUnit = depositAmountUnit.getAndSet(unit);
        boolean firstLoad = !loaded;
        loaded = true;
        // Log on startup and on change only, like a real service would; not on every refresh.
        if (firstLoad || previousDedupe != dedupe) {
            log.info("config: dedupe_enabled={}", dedupe);
            if (!dedupe) {
                log.warn("dedupe_enabled=false: redelivered events will be applied again");
            }
        }
        if (firstLoad || !previousUnit.equals(unit)) {
            log.info("config: deposit_amount_unit={}", unit);
        }
    }
}
