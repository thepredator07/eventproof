package dev.eventproof.wallet;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class PaymentsListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentsListener.class);

    private final EventParser parser;
    private final RiskClient risk;
    private final WalletService wallet;
    private final CrashBarrier crashBarrier;
    private final ConsumerStats stats;

    PaymentsListener(EventParser parser, RiskClient risk, WalletService wallet,
                     CrashBarrier crashBarrier, ConsumerStats stats) {
        this.parser = parser;
        this.risk = risk;
        this.wallet = wallet;
        this.crashBarrier = crashBarrier;
        this.stats = stats;
    }

    @KafkaListener(topics = "${wallet.topic}")
    void onRecord(ConsumerRecord<String, String> record) {
        WalletEvent event;
        try {
            event = parser.parse(record.value());
        } catch (PoisonMessageException e) {
            String msg = "failed to process record partition=%d offset=%d: %s"
                    .formatted(record.partition(), record.offset(), e.getMessage());
            log.error(msg);
            stats.error(msg);
            throw e; // retried forever by the error handler: the partition is blocked
        }

        risk.check(event);
        WalletService.Outcome outcome = wallet.apply(event, record.partition(), record.offset());
        stats.record(outcome);
        crashBarrier.afterCommit(event.event_id());
    }
}
