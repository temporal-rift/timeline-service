package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.TimelineServiceApplication;
import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.IndexedEventId;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import({TestcontainersConfiguration.class, JpaFutureEventEraIndexAdapter.class, JsonMapper.class})
class JpaFutureEventEraIndexAdapterTest {

    @Autowired
    FutureEventEraIndexPort eraIndex;

    @Test
    void objectiveOpeningIsImmutableAcrossDeliveriesAndPrivateStateChanges() {
        var game = UUID.randomUUID();
        var event = UUID.randomUUID();
        var outcome = UUID.randomUUID();
        var reference = new EraOpeningPublished(
                game,
                1,
                List.of(new EraOpeningPublished.Event(
                        event,
                        List.of(
                                new EraOpeningPublished.Branch(outcome, 60, true),
                                new EraOpeningPublished.Branch(UUID.randomUUID(), 40, true)))));
        eraIndex.pinObjectiveRules(game, 5);
        assertThat(eraIndex.objectiveEras(game)).isEqualTo(5);
        assertThat(eraIndex.open(reference)).isTrue();
        var writing = new Writing(UUID.randomUUID(), event, outcome, 61);
        eraIndex.saveWriting(game, 1, writing);
        assertThat(eraIndex.open(new EraOpeningPublished(game, 1, List.of()))).isFalse();
        assertThat(eraIndex.opening(game, 1)).contains(reference);
        assertThat(eraIndex.writing(game, 1)).contains(writing);
        assertThat(eraIndex.writing(game, 2)).isEmpty();
        var result = new EraResolutionCompleted(
                game, 1, List.of(new TerminalResolution(event, 0, TerminalState.STALLED, null)));
        eraIndex.complete(result);
        assertThat(eraIndex.settlement(game, 1)).contains(result);
    }

    @Test
    void findByGameIdAndEraNumber_returnsRowsInRevealIndexOrder_regardlessOfInsertionOrder() {
        var gameId = UUID.randomUUID();
        var eraNumber = 1;
        var eventId0 = UUID.randomUUID();
        var eventId1 = UUID.randomUUID();
        var eventId2 = UUID.randomUUID();

        eraIndex.add(eventId2, gameId, eraNumber, 2);
        eraIndex.add(eventId0, gameId, eraNumber, 0);
        eraIndex.add(eventId1, gameId, eraNumber, 1);

        assertThat(eraIndex.findByGameIdAndEraNumber(gameId, eraNumber))
                .extracting(IndexedEventId::eventId)
                .containsExactly(eventId0, eventId1, eventId2);
    }
}
