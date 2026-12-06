package dev.eventproof.wallet;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Fault hook for scenario S1: halt the JVM right after the DB commit of one chosen event,
 * before its offset is acknowledged. Armed only by the fault controller, never by the agent.
 */
@Component
class CrashBarrier {

    private static final Logger log = LoggerFactory.getLogger(CrashBarrier.class);

    private final AtomicReference<UUID> armed = new AtomicReference<>();

    void arm(UUID eventId) {
        armed.set(eventId);
    }

    void afterCommit(UUID eventId) {
        if (eventId.equals(armed.get())) {
            log.error("fatal: consumer process terminated unexpectedly");
            Runtime.getRuntime().halt(1);
        }
    }
}
