package dev.eventproof.wallet;

import java.time.Duration;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/** Calls the risk-service dependency (through Toxiproxy) before every effect. */
@Component
class RiskClient {

    private final RestClient client;
    private final String url;

    RiskClient(@Value("${wallet.risk-url}") String url) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(2));
        factory.setReadTimeout(Duration.ofSeconds(10));
        this.client = RestClient.builder().requestFactory(factory).build();
        this.url = url;
    }

    void check(WalletEvent e) {
        client.post()
                .uri(url)
                .body(Map.of("event_id", e.event_id().toString(), "account_id", e.account_id()))
                .retrieve()
                .toBodilessEntity();
    }
}
