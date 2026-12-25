package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.domain.event.CascadeCarriedForwardEvent;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.ParadoxCascaded;
import io.github.temporalrift.timeline.domain.event.ParadoxResolved;
import io.github.temporalrift.timeline.domain.event.SpecialRejectedEvent;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.ThreadRejectedEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;

class TimelineEventWireMapperTest {

    private final TimelineEventWireMapper mapper = new TimelineEventWireMapperImpl();

    @Test
    void toWire_eraResolutionCompleted_mapsEveryFieldPerTerminalState() {
        var gameId = UUID.randomUUID();
        var outcomeAppliedEventId = UUID.randomUUID();
        var winningOutcomeId = UUID.randomUUID();
        var cascadedEventId = UUID.randomUUID();
        var event = new EraResolutionCompleted(
                gameId,
                1,
                List.of(
                        new TerminalResolution(
                                outcomeAppliedEventId,
                                0,
                                TerminalResolution.TerminalState.OUTCOME_APPLIED,
                                winningOutcomeId),
                        new TerminalResolution(cascadedEventId, 1, TerminalResolution.TerminalState.CASCADED, null)));

        var actions = List.of(UUID.randomUUID());
        var copies = List.of(UUID.randomUUID());
        var wire = mapper.toWire(event, null, actions, copies);
        assertThat(wire.actionFactEventIds()).isEqualTo(actions);
        assertThat(wire.mimicCopyEventIds()).isEqualTo(copies);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(1);
        assertThat(wire.terminalResolutions()).hasSize(2);

        var outcomeAppliedWire = wire.terminalResolutions().get(0);
        assertThat(outcomeAppliedWire.eventId()).isEqualTo(outcomeAppliedEventId);
        assertThat(outcomeAppliedWire.revealIndex()).isZero();
        assertThat(outcomeAppliedWire.terminalState()).isEqualTo("OUTCOME_APPLIED");
        assertThat(outcomeAppliedWire.winningOutcomeId()).isEqualTo(winningOutcomeId);

        var cascadedWire = wire.terminalResolutions().get(1);
        assertThat(cascadedWire.eventId()).isEqualTo(cascadedEventId);
        assertThat(cascadedWire.revealIndex()).isEqualTo(1);
        assertThat(cascadedWire.terminalState()).isEqualTo("CASCADED");
        assertThat(cascadedWire.winningOutcomeId()).isNull();
    }

    @Test
    void toWire_outcomeApplied_carriesTheConsequentialErasures() {
        var erased = UUID.randomUUID();
        var event = new OutcomeApplied(
                UUID.randomUUID(),
                1,
                UUID.randomUUID(),
                UUID.randomUUID(),
                List.of(new Outcome(erased, "erased", 0, false, true)),
                List.of(erased));

        assertThat(mapper.toWire(event).consequentialErasures()).containsExactly(erased);
    }

    @Test
    void toWire_outcomeApplied_sendsAnEmptyListUnderTheServiceInclusion() {
        var event = new OutcomeApplied(
                UUID.randomUUID(),
                1,
                UUID.randomUUID(),
                UUID.randomUUID(),
                List.of(new Outcome(UUID.randomUUID(), "only", 100)),
                List.of());
        // Mirrors spring.jackson.default-property-inclusion: non_null, which the outbox serializes with.
        var json = JsonMapper.builder()
                .changeDefaultPropertyInclusion(inclusion -> inclusion.withValueInclusion(JsonInclude.Include.NON_NULL))
                .build()
                .writeValueAsString(mapper.toWire(event));

        assertThat(json).contains("\"consequentialErasures\":[]");
    }

    @Test
    void toWire_paradoxResolved_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var resolvedByPlayerIds = List.of(UUID.randomUUID(), UUID.randomUUID());
        var event = new ParadoxResolved(gameId, 1, paradoxId, resolvedByPlayerIds);

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(1);
        assertThat(wire.paradoxId()).isEqualTo(paradoxId);
        assertThat(wire.resolvedByPlayerIds()).isEqualTo(resolvedByPlayerIds);
    }

    @Test
    void toWire_paradoxCascaded_preservesAllFindingIdsAndSingleEventEffects() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var firstParadoxId = UUID.randomUUID();
        var secondParadoxId = UUID.randomUUID();
        var detonatorId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var event = new ParadoxCascaded(
                gameId,
                2,
                List.of(firstParadoxId, secondParadoxId),
                eventId,
                List.of(new Outcome(outcomeId, "outcome", 50)),
                List.of(detonatorId));

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.paradoxIds()).containsExactly(firstParadoxId, secondParadoxId);
        assertThat(wire.affectedEventId()).isEqualTo(eventId);
        assertThat(wire.carryForwardProbabilityState()).singleElement().satisfies(outcome -> {
            assertThat(outcome.outcomeId()).isEqualTo(outcomeId);
            assertThat(outcome.probability()).isEqualTo(50);
        });
        assertThat(wire.detonatedByPlayerIds()).containsExactly(detonatorId);
    }

    @Test
    void toWire_threadRejected_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var event = new ThreadRejectedEvent(gameId, 2, chainId, playerId, eventId, outcomeId, "ALREADY_PENDING");

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.eventId()).isEqualTo(eventId);
        assertThat(wire.outcomeId()).isEqualTo(outcomeId);
        assertThat(wire.reason()).isEqualTo("ALREADY_PENDING");
    }

    @Test
    void toWire_specialRejected_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var event = new SpecialRejectedEvent(
                gameId, 2, playerId, "TAPESTRY", chainId, targetEventId, targetOutcomeId, "CHAIN_TOO_SHORT");

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.specialAction().name()).isEqualTo("TAPESTRY");
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.targetEventId()).isEqualTo(targetEventId);
        assertThat(wire.targetOutcomeId()).isEqualTo(targetOutcomeId);
        assertThat(wire.reason()).isEqualTo("CHAIN_TOO_SHORT");
    }

    @Test
    void toWire_cascadeCarriedForward_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var event = new CascadeCarriedForwardEvent(gameId, 3, targetEventId, targetOutcomeId);

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(3);
        assertThat(wire.targetEventId()).isEqualTo(targetEventId);
        assertThat(wire.targetOutcomeId()).isEqualTo(targetOutcomeId);
    }
}
