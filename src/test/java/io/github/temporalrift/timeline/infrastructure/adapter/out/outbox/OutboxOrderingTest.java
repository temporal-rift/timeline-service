package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ContextConfiguration;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.TimelineServiceApplication;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import(TestcontainersConfiguration.class)
class OutboxOrderingTest {
    @Autowired
    OutboxEventJpaRepository repository;

    @Autowired
    JdbcClient jdbc;

    @Test
    void interruptedRevealBlocksOnlyItsGameUntilConfirmed() {
        var game = UUID.randomUUID().toString();
        var bands = enqueue(game);
        var acknowledgement = enqueue(game);
        var independent = enqueue(UUID.randomUUID().toString());
        jdbc.sql("UPDATE outbox_events SET status='SENDING' WHERE id=?")
                .param(bands)
                .update();
        assertThat(repository.unfinishedIds()).containsSubsequence(bands, acknowledgement);
        assertThat(repository.lockHead(acknowledgement)).isEmpty();
        assertThat(repository.lockHead(independent)).isPresent();
        repository.relayIfFirst(bands, row -> false);
        assertThat(repository.lockHead(acknowledgement)).isEmpty();
        repository.relayIfFirst(bands, row -> true);
        repository.flush();
        assertThat(repository.lockHead(acknowledgement)).isPresent();
    }

    private UUID enqueue(String key) {
        return repository
                .saveAndFlush(
                        OutboxEventEntity.pending(UUID.randomUUID(), "timeline.events", key, "{}", "{}", Instant.EPOCH))
                .id();
    }
}
