package dev.eventproof.wallet;

import java.util.UUID;

/** Body of a record on the {@code payments} topic. Field names match the JSON keys. */
public record WalletEvent(
        String run_id,
        UUID event_id,
        String account_id,
        int seq,
        String type,
        long amount_cents) {

    public long signedAmount() {
        return switch (type) {
            case "DEPOSIT" -> amount_cents;
            case "WITHDRAW" -> -amount_cents;
            default -> throw new PoisonMessageException("unknown event type: " + type);
        };
    }
}
