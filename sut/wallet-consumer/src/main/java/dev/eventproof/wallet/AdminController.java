package dev.eventproof.wallet;

import java.util.Map;
import java.util.UUID;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/admin")
class AdminController {

    private final ConsumerStats stats;
    private final RuntimeConfig config;
    private final CrashBarrier crashBarrier;
    private final NoiseEmitter noise;

    AdminController(ConsumerStats stats, RuntimeConfig config, CrashBarrier crashBarrier, NoiseEmitter noise) {
        this.stats = stats;
        this.config = config;
        this.crashBarrier = crashBarrier;
        this.noise = noise;
    }

    @GetMapping("/health")
    Map<String, Object> health() {
        return stats.snapshot();
    }

    @GetMapping("/config")
    Map<String, Object> config() {
        return Map.of("dedupe_enabled", config.dedupeEnabled(), "deposit_amount_unit", config.depositAmountUnit());
    }

    /** Fault-controller only. The tool gateway never exposes this endpoint to agents. */
    @PostMapping("/fault/crash-after-commit")
    Map<String, Object> armCrash(@RequestBody Map<String, String> body) {
        UUID eventId = UUID.fromString(body.get("event_id"));
        crashBarrier.arm(eventId);
        return Map.of("armed", eventId.toString());
    }

    /** Fault-controller only (scenario S10): turn misleading Kafka-client warnings on or off. */
    @PostMapping("/fault/noise")
    Map<String, Object> noise(@RequestBody Map<String, Boolean> body) {
        boolean on = Boolean.TRUE.equals(body.get("enabled"));
        noise.set(on);
        return Map.of("noise", on);
    }
}
