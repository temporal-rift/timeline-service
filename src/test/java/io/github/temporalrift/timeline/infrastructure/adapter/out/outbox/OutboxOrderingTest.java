package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import jakarta.persistence.EntityManager;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.TimelineServiceApplication;

@Transactional(propagation = Propagation.NOT_SUPPORTED)
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import(TestcontainersConfiguration.class)
class OutboxOrderingTest {
    @Autowired
    OutboxEventJpaRepository repository;

    @Autowired
    EntityManager entityManager;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    KafkaContainer kafka;

    @Test
    void replacementFencesOwnerPausedAfterTheOwnershipCheck() throws Exception {
        var game = UUID.randomUUID().toString();
        var reveal = enqueue(game);
        enqueue(game);
        var paused = repository.claimNext().orElseThrow();
        var config = Map.<String, Object>of(
                "bootstrap.servers",
                kafka.getBootstrapServers(),
                "key.serializer",
                StringSerializer.class,
                "value.serializer",
                StringSerializer.class);
        var factory = new DefaultKafkaProducerFactory<String, Object>(config);
        var template = new KafkaTemplate<>(factory);
        var replacement = new FencedOutboxPublisher(template, repository);
        var delayed = mock(OutboxEventJpaRepository.class);
        var stale = new FencedOutboxPublisher(template, delayed);
        var head = MessageBuilder.withPayload("H")
                .setHeader(KafkaHeaders.KEY, game)
                .build();
        var next = MessageBuilder.withPayload("N")
                .setHeader(KafkaHeaders.KEY, game)
                .build();
        when(delayed.owns(reveal, paused.token())).thenAnswer(invocation -> {
            assertThat(repository.owns(reveal, paused.token())).isTrue();
            expireClaim(reveal);
            var retry = repository.claimNext().orElseThrow();
            assertThat(replacement.send(retry, head)).isTrue();
            assertThat(repository.confirm(retry)).isTrue();
            var successor = repository.claimNext().orElseThrow();
            assertThat(replacement.send(successor, next)).isTrue();
            assertThat(repository.confirm(successor)).isTrue();
            return true;
        });
        assertThatThrownBy(() -> stale.send(paused, head))
                .satisfies(error -> assertThat(error instanceof ExecutionException ? error.getCause() : error)
                        .isInstanceOf(ProducerFencedException.class));
        assertThat(repository.claimNext()).isEmpty();
        assertThat(replacement.send(paused, head)).isFalse();
        assertOnlyOrderedDeliveries(game);
    }

    private void assertOnlyOrderedDeliveries(String game) {
        var config = Map.<String, Object>of(
                "bootstrap.servers",
                kafka.getBootstrapServers(),
                "key.deserializer",
                StringDeserializer.class,
                "value.deserializer",
                StringDeserializer.class,
                "enable.auto.commit",
                false,
                "isolation.level",
                "read_uncommitted");
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            var partitions = consumer.partitionsFor("timeline.events").stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            var values = new ArrayList<String>();
            for (int attempt = 0; attempt < 5; attempt++) {
                consumer.poll(Duration.ofSeconds(1)).forEach(entry -> {
                    if (game.equals(entry.key())) {
                        values.add(entry.value());
                    }
                });
                if (partitions.stream().allMatch(p -> consumer.position(p) >= end.get(p))) {
                    break;
                }
            }
            assertThat(partitions).allMatch(p -> consumer.position(p) >= end.get(p));
            assertThat(values).containsExactly("H", "N");
        }
    }

    @Test
    void interruptedRevealBlocksOnlyItsGameUntilConfirmed() {
        var game = UUID.randomUUID().toString();
        var bands = enqueue(game);
        var acknowledgement = enqueue(game);
        var independent = enqueue(UUID.randomUUID().toString());
        transactions.executeWithoutResult(status -> entityManager
                .createNativeQuery("UPDATE outbox_events SET status='SENDING' WHERE id=:id")
                .setParameter("id", bands)
                .executeUpdate());

        transactions.executeWithoutResult(status -> {
            assertThat(repository.lockNextHead())
                    .get()
                    .extracting(OutboxEventEntity::id)
                    .isEqualTo(bands);
            var other = CompletableFuture.supplyAsync(repository::claimNext)
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join()
                    .orElseThrow();
            assertThat(other.event().id()).isEqualTo(independent);
            assertThat(repository.confirm(other)).isTrue();
        });
        var abandoned = repository.claimNext().orElseThrow();
        assertThat(abandoned.event().id()).isEqualTo(bands);
        assertThat(repository.claimNext()).isEmpty();
        // Another transaction can immediately lock the row while a delivery is in flight.
        transactions.executeWithoutResult(status -> assertThat(entityManager
                        .createNativeQuery("SELECT id FROM outbox_events WHERE id=:id FOR UPDATE NOWAIT", UUID.class)
                        .setParameter("id", bands)
                        .getSingleResult())
                .isEqualTo(bands));
        expireClaim(bands);
        var retry = repository.claimNext().orElseThrow();
        assertThat(retry.event().id()).isEqualTo(bands);
        assertThat(repository.confirm(abandoned)).isFalse();
        assertThat(repository.claimNext()).isEmpty();
        assertThat(repository.confirm(retry)).isTrue();
        var ack = repository.claimNext().orElseThrow();
        assertThat(ack.event().id()).isEqualTo(acknowledgement);
        assertThat(repository.confirm(ack)).isTrue();
        assertThat(repository.claimNext()).isEmpty();
    }

    private UUID enqueue(String key) {
        return repository
                .saveAndFlush(
                        OutboxEventEntity.pending(UUID.randomUUID(), "timeline.events", key, "{}", "{}", Instant.EPOCH))
                .id();
    }

    private void expireClaim(UUID eventId) {
        transactions.executeWithoutResult(status -> entityManager
                .createNativeQuery(
                        "UPDATE outbox_delivery_claim SET expires_at=CURRENT_TIMESTAMP WHERE event_id=:eventId")
                .setParameter("eventId", eventId)
                .executeUpdate());
    }
}
