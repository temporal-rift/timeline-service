package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;

interface ProcessedEventJpaRepository extends Repository<ProcessedEventEntity, ProcessedEventEntity.Key> {
    boolean existsByConsumer(String consumer);

    boolean existsByEventIdAndConsumer(UUID eventId, String consumer);

    @Modifying
    @Query(value = """
            INSERT INTO processed_events (event_id, consumer)
            VALUES (:eventId, :consumer)
            ON CONFLICT (event_id, consumer) DO NOTHING
            """, nativeQuery = true)
    int claim(UUID eventId, String consumer);
}
