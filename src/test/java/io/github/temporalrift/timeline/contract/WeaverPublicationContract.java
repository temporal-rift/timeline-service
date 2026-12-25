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

public interface WeaverPublicationContract {
    TransactionOperations transactions();

    WeaverPublicationStore publications();

    @Test
    default void rollbackReplayAndClosurePreserveEvidenceAndConnectionRevision() {
        var game = UUID.randomUUID();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var connection = new WeaverConnectionStatePublished(
                game, 1, UUID.randomUUID(), List.of(), List.of(), List.of(), List.of(), null);
        transactions().executeWithoutResult(tx -> {
            var state = publications().lock(game);
            publications()
                    .save(
                            game,
                            state.recordEvidence(1, state.evidence(1).action(first))
                                    .connect(connection));
            tx.setRollbackOnly();
        });
        transactions().executeWithoutResult(tx -> {
            var empty = publications().lock(game);
            assertThat(empty).isEqualTo(new WeaverPublicationState());
            publications()
                    .save(
                            game,
                            empty.recordEvidence(1, empty.evidence(1).action(first))
                                    .connect(connection));
        });
        transactions().executeWithoutResult(tx -> {
            var state = publications().lock(game);
            var next = state.recordEvidence(1, state.evidence(1).action(first).copy(second))
                    .connect(connection)
                    .close(1);
            assertThat(next.connections().get(1).revision()).isEqualTo(1);
            publications().save(game, next);
        });
        transactions().executeWithoutResult(tx -> {
            var last = publications().lock(game);
            assertThat(last.evidence(1).actions()).containsExactly(first);
            assertThat(last.evidence(1).copies()).containsExactly(second);
            assertThat(last.evidence(2).actions()).isEmpty();
            var late = last.evidence(1).action(UUID.randomUUID());
            assertThatThrownBy(() -> last.recordEvidence(1, late)).isInstanceOf(IllegalStateException.class);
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
            assertThat(latest.evidence(1).actions()).containsExactlyInAnyOrder(first, second);
        });
    }

    private void appendPublication(UUID game, UUID id) {
        transactions().executeWithoutResult(tx -> {
            var state = publications().lock(game);
            publications().save(game, state.recordEvidence(1, state.evidence(1).action(id)));
        });
    }
}
