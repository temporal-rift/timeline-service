package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.Optional;
import java.util.UUID;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface OutboxEventJpaRepository extends JpaRepository<OutboxEventEntity, UUID> {
    int countByStatusNot(OutboxStatus status);

    default int pendingPublications() {
        return countByStatusNot(OutboxStatus.SENT);
    }

    String TOKEN_PARAMETER = "token";

    @Query(value = """
            SELECT candidate.* FROM outbox_events candidate
            WHERE candidate.status <> 'SENT'
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_events earlier
                  WHERE earlier.message_key = candidate.message_key
                    AND earlier.seq < candidate.seq AND earlier.status <> 'SENT'
              )
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_delivery_claim lease
                  WHERE lease.event_id = candidate.id AND lease.expires_at > CURRENT_TIMESTAMP
              )
            ORDER BY candidate.seq LIMIT 1 FOR UPDATE OF candidate SKIP LOCKED
            """, nativeQuery = true)
    Optional<OutboxEventEntity> lockNextHead();

    @Modifying
    @Query(value = """
            INSERT INTO outbox_delivery_claim(event_id, token, expires_at)
            VALUES (:id, :token, clock_timestamp() + interval '2 minutes')
            ON CONFLICT(event_id) DO UPDATE SET token=excluded.token, expires_at=excluded.expires_at
            WHERE outbox_delivery_claim.expires_at <= CURRENT_TIMESTAMP
            """, nativeQuery = true)
    int acquire(@Param("id") UUID id, @Param(TOKEN_PARAMETER) UUID token);

    @Modifying
    @Query(value = "DELETE FROM outbox_delivery_claim WHERE event_id=:id AND token=:token", nativeQuery = true)
    int release(@Param("id") UUID id, @Param(TOKEN_PARAMETER) UUID token);

    @Query(value = """
            SELECT EXISTS (SELECT 1 FROM outbox_delivery_claim
            WHERE event_id=:id AND token=:token AND expires_at > CURRENT_TIMESTAMP)
            """, nativeQuery = true)
    boolean owns(@Param("id") UUID id, @Param(TOKEN_PARAMETER) UUID token);

    record Delivery(OutboxEventEntity event, UUID token) {}

    /** Commit the lease before broker I/O. A crashed worker leaves its head eligible after expiry. */
    @Transactional
    default Optional<Delivery> claimNext() {
        var token = UUID.randomUUID();
        return lockNextHead().filter(row -> acquire(row.id(), token) == 1).map(row -> new Delivery(row, token));
    }

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<OutboxEventEntity> findLockedById(UUID id);

    /** Lock in the same order as acquisition. A superseded worker cannot confirm a newer owner's send. */
    @Transactional
    default boolean confirm(Delivery delivery) {
        var id = delivery.event().id();
        var row = findLockedById(id);
        if (row.isEmpty() || release(id, delivery.token()) == 0) {
            return false;
        }
        row.orElseThrow().markSent();
        return true;
    }
}
