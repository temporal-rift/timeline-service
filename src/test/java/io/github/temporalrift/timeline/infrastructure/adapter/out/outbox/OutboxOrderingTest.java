package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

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
    JdbcClient jdbc;

    @Autowired
    TransactionTemplate transactions;

    @Test
    void interruptedRevealBlocksOnlyItsGameUntilConfirmed() {
        var game = UUID.randomUUID().toString();
        var bands = enqueue(game);
        var acknowledgement = enqueue(game);
        var independent = enqueue(UUID.randomUUID().toString());
        jdbc.sql("UPDATE outbox_events SET status='SENDING' WHERE id=?")
                .param(bands)
                .update();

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
        jdbc.sql("SELECT id FROM outbox_events WHERE id=? FOR UPDATE NOWAIT")
                .param(bands)
                .query(UUID.class)
                .single();
        jdbc.sql("UPDATE outbox_delivery_claim SET expires_at=CURRENT_TIMESTAMP WHERE event_id=?")
                .param(bands)
                .update();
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
}
