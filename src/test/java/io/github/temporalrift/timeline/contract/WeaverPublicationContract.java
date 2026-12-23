package io.github.temporalrift.timeline.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionOperations;

import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;
import io.github.temporalrift.timeline.domain.port.out.WeaverPublicationStore;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverPublicationState.Snapshot;

public interface WeaverPublicationContract {
    TransactionOperations transactions();

    WeaverPublicationStore publications();

    @Test
    default void rollbackReplayAndClosurePreserveTheExactManifest() {
        var game = UUID.randomUUID();
        var chain = UUID.randomUUID();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var snapshot = new Snapshot(chain, "COMPLETED", List.of(UUID.randomUUID()), null);
        var connection = new WeaverConnectionStatePublished(
                game, 1, UUID.randomUUID(), List.of(), List.of(), List.of(), List.of(), null);
        transactions().executeWithoutResult(tx -> {
            publications()
                    .save(
                            game,
                            publications()
                                    .lock(game)
                                    .advance(snapshot, 1, first)
                                    .connect(connection));
            tx.setRollbackOnly();
        });
        transactions().executeWithoutResult(tx -> {
            var empty = publications().lock(game);
            assertThat(empty).isEqualTo(new WeaverPublicationState());
            publications().save(game, empty.advance(snapshot, 1, first).connect(connection));
        });
        transactions().executeWithoutResult(tx -> {
            var next = publications()
                    .lock(game)
                    .advance(snapshot, 1, first)
                    .advance(snapshot, 1, second)
                    .connect(connection)
                    .close(1);
            assertThat(next.revision()).isEqualTo(1);
            assertThat(next.connections().get(1).revision()).isEqualTo(1);
            publications().save(game, next);
        });
        transactions().executeWithoutResult(tx -> {
            var last = publications().lock(game);
            assertThat(last.manifest(1)).containsExactly(first, second);
            assertThat(last.manifest(2)).isEmpty();
            var late = UUID.randomUUID();
            assertThatThrownBy(() -> last.advance(snapshot, 1, late)).isInstanceOf(IllegalStateException.class);
            assertThat(last.advance(new Snapshot(UUID.randomUUID(), "ACTIVE", List.of(), null), 2, null)
                            .revision())
                    .isEqualTo(2);
        });
    }

    @Test
    default void competingFirstWritersRetainBothIdentities() throws Exception {
        var game = UUID.randomUUID();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var a = CompletableFuture.runAsync(() -> appendPublication(game, first));
        var b = CompletableFuture.runAsync(() -> appendPublication(game, second));
        CompletableFuture.allOf(a, b).get(15, TimeUnit.SECONDS);
        transactions().executeWithoutResult(tx -> {
            var latest = publications().lock(game);
            assertThat(latest.revision()).isEqualTo(2);
            assertThat(latest.manifest(1)).containsExactlyInAnyOrder(first, second);
        });
    }

    private void appendPublication(UUID game, UUID id) {
        transactions()
                .executeWithoutResult(tx -> publications()
                        .save(
                                game,
                                publications()
                                        .lock(game)
                                        .advance(new Snapshot(id, "ACTIVE", List.of(id), null), 1, id)));
    }
}
