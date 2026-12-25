package io.github.temporalrift.timeline.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.IndexedEventId;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.ObjectiveRules;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;

public interface FutureEventEraIndexPortContract {

    FutureEventEraIndexPort eraIndex();

    @Test
    default void latestConnectionEraIgnoresUninitializedRowsButIncludesClearedLineages() {
        var index = eraIndex();
        var game = UUID.randomUUID();
        var other = UUID.randomUUID();
        var empty = WeaverConnections.atOpening(WeaverConnections.Lineage.EMPTY, Map.of(), List.of());
        index.open(new EraOpeningPublished(other, 5, List.of()));
        index.saveConnections(other, 5, empty);
        index.open(new EraOpeningPublished(game, 3, List.of()));
        assertThat(index.latestConnectionEra(game)).isEmpty();
        index.open(new EraOpeningPublished(game, 2, List.of()));
        index.saveConnections(game, 2, empty);
        assertThat(index.latestConnectionEra(game)).contains(2);
        index.saveConnections(game, 3, empty);
        assertThat(index.latestConnectionEra(game)).contains(3);
    }

    @Test
    default void originalSeatsAreImmutableAcrossRedeliveryAndScopedToTheGame() {
        var game = UUID.randomUUID();
        var other = UUID.randomUUID();
        var seats = List.of(new UUID(0, 3), new UUID(0, 1), new UUID(0, 2));
        var rules = new ObjectiveRules(5, seats);
        var reordered = new ObjectiveRules(5, seats.reversed());
        var index = eraIndex();
        assertThatThrownBy(() -> index.objectiveEras(game))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Missing game rules");
        index.pinObjectiveRules(game, rules);
        index.pinObjectiveRules(game, rules);
        index.pinObjectiveRules(other, reordered);
        assertThatThrownBy(() -> index.pinObjectiveRules(game, reordered)).isInstanceOf(IllegalStateException.class);
        assertThat(index.objectiveRules(game)).contains(rules);
        assertThat(index.objectiveRules(other)).contains(reordered);
        assertThat(index.objectiveEras(game)).isEqualTo(5);
    }

    @Test
    default void rejectsEmptyDuplicateAndUnknownSeats() {
        var player = UUID.randomUUID();
        var duplicate = List.of(player, player);
        List<UUID> empty = List.of();
        assertThatThrownBy(() -> new ObjectiveRules(5, empty)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ObjectiveRules(5, duplicate)).isInstanceOf(IllegalArgumentException.class);
        var seats = List.of(player);
        assertThatThrownBy(() -> new ObjectiveRules(0, seats)).isInstanceOf(IllegalArgumentException.class);
        var rules = new ObjectiveRules(5, List.of(player));
        var missing = UUID.randomUUID();
        assertThatThrownBy(() -> rules.seatOf(missing)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("era index: events of a game and era come back ordered by reveal index")
    default void eraIndex_ordersByRevealIndexWithinGameAndEra() {
        var gameId = UUID.randomUUID();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var third = UUID.randomUUID();
        eraIndex().add(second, gameId, 1, 1);
        eraIndex().add(third, gameId, 1, 2);
        eraIndex().add(first, gameId, 1, 0);
        eraIndex().add(UUID.randomUUID(), gameId, 2, 0);
        eraIndex().add(UUID.randomUUID(), UUID.randomUUID(), 1, 0);

        assertThat(eraIndex().findByGameIdAndEraNumber(gameId, 1))
                .containsExactly(
                        new IndexedEventId(first, 0), new IndexedEventId(second, 1), new IndexedEventId(third, 2));
        assertThat(eraIndex().findByGameIdAndEraNumber(gameId, 3)).isEmpty();
    }

    @Test
    @DisplayName("era index: indexing an event again replaces its entry")
    default void eraIndex_reindexingAnEventReplacesItsEntry() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        eraIndex().add(eventId, gameId, 1, 0);

        eraIndex().add(eventId, gameId, 1, 4);

        assertThat(eraIndex().findByGameIdAndEraNumber(gameId, 1)).containsExactly(new IndexedEventId(eventId, 4));
    }
}
