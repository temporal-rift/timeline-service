package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.HashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.infrastructure.adapter.out.outbox.OutboxEventJpaRepository.Delivery;

/** A replacement obtains a new Kafka epoch before checking ownership. No database lock spans broker I/O. */
@Component
@Profile("!in-memory")
class FencedOutboxPublisher {
    private final KafkaTemplate<String, Object> template;
    private final OutboxEventJpaRepository repository;

    FencedOutboxPublisher(KafkaTemplate<String, Object> template, OutboxEventJpaRepository repository) {
        this.template = template;
        this.repository = repository;
    }

    boolean send(Delivery delivery, Message<?> message)
            throws InterruptedException, ExecutionException, TimeoutException {
        var messageRecord = template.getMessageConverter()
                .fromMessage(message, delivery.event().topic());
        var config = new HashMap<>(template.getProducerFactory().getConfigurationProperties());
        config.put(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG,
                "timeline-outbox-" + delivery.event().messageKey());
        try (var producer = new KafkaProducer<Object, Object>(config)) {
            producer.initTransactions();
            // A worker paused before initialization may have fenced its successor. It must still own the row.
            if (!repository.owns(delivery.event().id(), delivery.token())
                    || Thread.currentThread().isInterrupted()) {
                return false;
            }
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(
                            messageRecord.topic(),
                            messageRecord.partition(),
                            messageRecord.timestamp(),
                            messageRecord.key(),
                            messageRecord.value(),
                            messageRecord.headers()))
                    .get(10, TimeUnit.SECONDS);
            producer.commitTransaction();
            return true;
        }
    }
}
