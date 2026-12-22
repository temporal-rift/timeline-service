package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import io.github.temporalrift.timeline.domain.port.out.EventFence;
import io.github.temporalrift.timeline.infrastructure.adapter.out.persistence.EventFenceJpaRepository;

/**
 * The source fence of a real simulation lane: the broker's end offset of every inbound partition when the
 * open context opened. A record below that offset was already in the log before the context opened, so it belongs to
 * an earlier context or to none, even if no consumer had reached it yet.
 */
@Component
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
@Profile("!in-memory")
class KafkaEventFenceAdapter implements EventFence {

    private static final List<String> TOPICS = List.of("game.events", "game.round-resolution");
    private static final Duration BROKER_TIMEOUT = Duration.ofSeconds(10);

    private final EventFenceJpaRepository repository;
    private final Supplier<Admin> adminFactory;
    private Admin admin;
    private final AtomicReference<Map<TopicPartition, Long>> fence = new AtomicReference<>();

    @Autowired
    KafkaEventFenceAdapter(EventFenceJpaRepository repository, KafkaAdmin kafkaAdmin) {
        this(repository, () -> Admin.create(kafkaAdmin.getConfigurationProperties()));
    }

    KafkaEventFenceAdapter(EventFenceJpaRepository repository, Supplier<Admin> adminFactory) {
        this.repository = repository;
        this.adminFactory = adminFactory;
    }

    @Override
    public boolean isFenced(String topic, int partition, long offset) {
        var current = fence.get();
        if (current == null) {
            fence.compareAndSet(null, load());
            current = fence.get();
        }
        var nextOffset = current.get(new TopicPartition(topic, partition));
        return nextOffset != null && offset < nextOffset;
    }

    @Override
    public void capture() {
        try {
            var client = client();
            var descriptions = client.describeTopics(TOPICS).topicNameValues();
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            for (var entry : descriptions.entrySet()) {
                var description = described(entry.getValue());
                if (description != null) {
                    description
                            .partitions()
                            .forEach(partition -> request.put(
                                    new TopicPartition(entry.getKey(), partition.partition()), OffsetSpec.latest()));
                }
            }
            if (!request.isEmpty()) {
                client.listOffsets(request)
                        .all()
                        .get(BROKER_TIMEOUT.toSeconds(), TimeUnit.SECONDS)
                        .forEach((partition, info) ->
                                repository.advance(partition.topic(), partition.partition(), info.offset()));
            }
            fence.set(load());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while recording the event fence", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not record the event fence", e);
        }
    }

    /** A topic nothing was ever published to does not exist yet, and holds no record to fence. */
    private static TopicDescription described(KafkaFuture<TopicDescription> description)
            throws InterruptedException, ExecutionException, TimeoutException {
        try {
            return description.get(BROKER_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return null;
            }
            throw e;
        }
    }

    private Map<TopicPartition, Long> load() {
        var loaded = new HashMap<TopicPartition, Long>();
        repository
                .findAllProjectedBy()
                .forEach(offset -> loaded.put(
                        new TopicPartition(offset.getTopic(), offset.getPartitionNumber()), offset.getNextOffset()));
        return Map.copyOf(loaded);
    }

    private synchronized Admin client() {
        if (admin == null) {
            admin = adminFactory.get();
        }
        return admin;
    }

    @PreDestroy
    synchronized void close() {
        if (admin != null) {
            admin.close(BROKER_TIMEOUT);
            admin = null;
        }
    }
}
