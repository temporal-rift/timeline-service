package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.infrastructure.adapter.out.outbox.OutboxEventJpaRepository.Delivery;

/** Lease one game head at a time. Kafka I/O runs between the claim and confirmation transactions. */
@Component
@Profile("!in-memory")
class OutboxRelay {

    static final int MAX_PER_SWEEP = 100;
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxEventJpaRepository repository;
    private final FencedOutboxPublisher publisher;
    private final ObjectMapper objectMapper;

    OutboxRelay(OutboxEventJpaRepository repository, FencedOutboxPublisher publisher, ObjectMapper objectMapper) {
        this.repository = repository;
        this.publisher = publisher;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelay = 1000)
    void relay() {
        for (int count = 0; count < MAX_PER_SWEEP && !Thread.currentThread().isInterrupted(); count++) {
            var next = repository.claimNext();
            if (next.isEmpty() || Thread.currentThread().isInterrupted()) {
                return;
            }
            var delivery = next.orElseThrow();
            if (send(delivery) && !repository.confirm(delivery)) {
                log.warn(
                        "Lost delivery lease for outbox event {}",
                        delivery.event().id());
            }
        }
    }

    /** A failed build or broker transaction leaves the leased head available for recovery after expiry. */
    private boolean send(Delivery delivery) {
        var row = delivery.event();
        try {
            var headers = objectMapper.readValue(row.headers(), Map.class);
            var payload = objectMapper.readValue(row.payload(), Object.class);
            var message = MessageBuilder.withPayload(payload)
                    .copyHeaders(headers)
                    .setHeader(KafkaHeaders.TOPIC, row.topic())
                    .setHeader(KafkaHeaders.KEY, row.messageKey())
                    .build();
            if (!publisher.send(delivery, message)) {
                return false;
            }
            log.debug("Relayed outbox event {} to {}", row.id(), row.topic());
            return true;
        } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            log.warn(
                    "Interrupted relaying outbox event {} to {} — will retry after lease expiry",
                    row.id(),
                    row.topic());
            return false;
        } catch (Exception e) {
            log.warn("Failed to relay outbox event {} to {} — will retry after lease expiry", row.id(), row.topic(), e);
            return false;
        }
    }
}
