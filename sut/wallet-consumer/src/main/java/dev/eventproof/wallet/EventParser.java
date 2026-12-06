package dev.eventproof.wallet;

import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class EventParser {

    private final JsonMapper mapper = JsonMapper.builder().build();

    WalletEvent parse(String body) {
        WalletEvent event;
        try {
            event = mapper.readValue(body, WalletEvent.class);
        } catch (RuntimeException e) {
            throw new PoisonMessageException("cannot deserialize payload", e);
        }
        if (event.event_id() == null || event.account_id() == null || event.type() == null) {
            throw new PoisonMessageException("payload missing required fields");
        }
        event.signedAmount(); // validates type
        return event;
    }
}
