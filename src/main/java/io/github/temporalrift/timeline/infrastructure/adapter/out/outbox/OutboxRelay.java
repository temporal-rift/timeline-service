package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/** Lease one game head at a time. Kafka I/O runs between the claim and confirmation transactions. */
@Component
@Profile("!in-memory")
class OutboxRelay {

    static final int MAX_PER_SWEEP = 100;
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxEventJpaRepository repository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    OutboxRelay(
            OutboxEventJpaRepository repository,
            KafkaTemplate<String, Object> kafkaTemplate,
            ObjectMapper objectMapper) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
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
            if (send(delivery.event()) && !repository.confirm(delivery)) {
                log.warn(
                        "Lost delivery lease for outbox event {}",
                        delivery.event().id());
            }
        }
    }

    /**
     * @return true if the row was fully built and Kafka confirmed the send within the wait window.
     *     Building the message (header/payload deserialization) is inside the same try/catch as the
     *     send itself — a failure there must also revert the row to PENDING, not leave it stuck SENDING.
     */
    private boolean send(OutboxEventEntity row) {
        try {
            var headers = objectMapper.readValue(row.headers(), Map.class);
            var payload = objectMapper.readValue(row.payload(), Object.class);
            var message = MessageBuilder.withPayload(payload)
                    .copyHeaders(headers)
                    .setHeader(KafkaHeaders.TOPIC, row.topic())
                    .setHeader(KafkaHeaders.KEY, row.messageKey())
                    .build();
            kafkaTemplate.send(message).get(10, TimeUnit.SECONDS);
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
