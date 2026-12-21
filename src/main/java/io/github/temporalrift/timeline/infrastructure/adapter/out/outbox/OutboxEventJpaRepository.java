package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

interface OutboxEventJpaRepository extends JpaRepository<OutboxEventEntity, UUID> {
    @Query(value = "SELECT id FROM outbox_events WHERE status <> 'SENT' ORDER BY seq", nativeQuery = true)
    List<UUID> unfinishedIds();

    @Query(value = """
            SELECT candidate.* FROM outbox_events candidate
            WHERE candidate.id = :id AND candidate.status <> 'SENT'
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_events earlier
                  WHERE earlier.message_key = candidate.message_key
                    AND earlier.seq < candidate.seq AND earlier.status <> 'SENT'
              )
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    Optional<OutboxEventEntity> lockHead(@Param("id") UUID id);

    /** A crash releases the claim. A broker-confirmed send may repeat with the same event ID. */
    @Transactional
    default void relayIfFirst(UUID id, Predicate<OutboxEventEntity> send) {
        lockHead(id).filter(send).ifPresent(OutboxEventEntity::markSent);
    }
}
