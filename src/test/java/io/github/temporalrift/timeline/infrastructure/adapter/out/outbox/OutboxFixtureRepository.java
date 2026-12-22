package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import java.util.UUID;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

@Transactional
interface OutboxFixtureRepository extends Repository<OutboxEventEntity, UUID> {
    @Modifying
    @Query("update OutboxEventEntity event set event.status = SENDING where event.id = :id")
    void interruptDelivery(UUID id);

    @Modifying
    @Query(value = """
            UPDATE outbox_delivery_claim SET expires_at=CURRENT_TIMESTAMP WHERE event_id=:id
            """, nativeQuery = true)
    void expireClaim(UUID id);

    @Query(value = "SELECT id FROM outbox_events WHERE id=:id FOR UPDATE NOWAIT", nativeQuery = true)
    UUID lockImmediately(UUID id);
}
