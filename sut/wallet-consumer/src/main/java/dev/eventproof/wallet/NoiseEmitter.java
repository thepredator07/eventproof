package dev.eventproof.wallet;

import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Scenario S10 only: harmless but alarming Kafka-client warnings, the kind of background noise real
 * consumers log all the time. They point at the broker while the real cause is elsewhere.
 * Armed by the fault controller; cleared by a restart. Never reachable through agent tools.
 */
@Component
class NoiseEmitter {

    private static final Logger kafkaLog = LoggerFactory.getLogger("org.apache.kafka.clients.NetworkClient");

    private final AtomicBoolean enabled = new AtomicBoolean(false);
    private long tick;

    void set(boolean on) {
        enabled.set(on);
    }

    @Scheduled(fixedDelay = 4000)
    void emit() {
        if (!enabled.get()) {
            return;
        }
        tick++;
        if (tick % 3 == 0) {
            kafkaLog.warn("[Consumer clientId=consumer-wallet-cg-1, groupId=wallet-cg] Error sending fetch "
                    + "request (sessionId=INVALID, epoch=INITIAL) to node 1: request timed out");
        } else {
            kafkaLog.warn("[Consumer clientId=consumer-wallet-cg-1, groupId=wallet-cg] Disconnecting from node 1 "
                    + "due to request timeout.");
        }
    }
}
