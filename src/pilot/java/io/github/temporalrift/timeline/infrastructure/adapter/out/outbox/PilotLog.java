package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

record PilotLog(String bootstrapServers) {
    record Entry(String topic, String key, String payload, Map<String, List<String>> headers) {
        String eventId() {
            return new String(Base64.getDecoder().decode(headers.get("eventId").getFirst()), UTF_8);
        }
    }

    List<Entry> read(String game) {
        var config = Map.<String, Object>of(
                "bootstrap.servers",
                bootstrapServers,
                "key.deserializer",
                StringDeserializer.class,
                "value.deserializer",
                ByteArrayDeserializer.class,
                "enable.auto.commit",
                false,
                "isolation.level",
                "read_uncommitted");
        try (var consumer = new KafkaConsumer<String, byte[]>(config)) {
            var partitions = consumer.partitionsFor(OutboxMessages.TIMELINE_EVENTS_TOPIC).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            assertThat(partitions).isNotEmpty();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            var entries = new ArrayList<Entry>();
            for (int attempt = 0; attempt < 10; attempt++) {
                consumer.poll(Duration.ofSeconds(1)).forEach(entry -> {
                    if (game.equals(entry.key())) {
                        var headers = new TreeMap<String, List<String>>();
                        entry.headers()
                                .forEach(h -> headers.computeIfAbsent(h.key(), ignored -> new ArrayList<>())
                                        .add(Base64.getEncoder().encodeToString(h.value())));
                        entries.add(new Entry(entry.topic(), entry.key(), new String(entry.value(), UTF_8), headers));
                    }
                });
                if (partitions.stream().allMatch(p -> consumer.position(p) >= end.get(p))) {
                    break;
                }
            }
            assertThat(partitions).allMatch(p -> consumer.position(p) >= end.get(p));
            return entries;
        }
    }
}
