package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.PublicChainState;
import io.github.temporalrift.asyncapi.timelineevents.GeneratedChannelContract.PublicChainStatus;
import io.github.temporalrift.timeline.domain.event.CascadeCarriedForwardEvent;
import io.github.temporalrift.timeline.domain.event.ChainBrokenEvent;
import io.github.temporalrift.timeline.domain.event.ChainCompletedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkAddedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkInvalidatedEvent;
import io.github.temporalrift.timeline.domain.event.ChainLinkThreadedEvent;
import io.github.temporalrift.timeline.domain.event.ChainProtectionArmedEvent;
import io.github.temporalrift.timeline.domain.event.ChainProtectionConsumedEvent;
import io.github.temporalrift.timeline.domain.event.ChainReAnchoredEvent;
import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.InvalidationCause;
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
                firstParadoxId,
                List.of(firstParadoxId, secondParadoxId),
                eventId,
                List.of(new Outcome(outcomeId, "outcome", 50)),
                List.of(detonatorId));

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.paradoxId()).isEqualTo(firstParadoxId);
        assertThat(wire.paradoxIds()).containsExactly(firstParadoxId, secondParadoxId);
        assertThat(wire.affectedEventId()).isEqualTo(eventId);
        assertThat(wire.carryForwardProbabilityState()).singleElement().satisfies(outcome -> {
            assertThat(outcome.outcomeId()).isEqualTo(outcomeId);
            assertThat(outcome.probability()).isEqualTo(50);
        });
        assertThat(wire.detonatedByPlayerIds()).containsExactly(detonatorId);
    }

    @Test
    void toWire_chainLinkThreaded_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var outcomeId = UUID.randomUUID();
        var event = new ChainLinkThreadedEvent(gameId, 2, chainId, playerId, eventId, outcomeId);

        var wire = mapper.toWire(event, null);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.eventId()).isEqualTo(eventId);
        assertThat(wire.outcomeId()).isEqualTo(outcomeId);
    }

    @Test
    void toWire_chainLinkAdded_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var linkedEventId = UUID.randomUUID();
        var linkedOutcomeId = UUID.randomUUID();
        var previousLinkEventId = UUID.randomUUID();
        var event = new ChainLinkAddedEvent(
                gameId, chainId, playerId, linkedEventId, linkedOutcomeId, 2, previousLinkEventId, 3);

        var wire = mapper.toWire(event, null);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.linkedEventId()).isEqualTo(linkedEventId);
        assertThat(wire.linkedOutcomeId()).isEqualTo(linkedOutcomeId);
        assertThat(wire.chainLength()).isEqualTo(2);
        assertThat(wire.previousLinkEventId()).isEqualTo(previousLinkEventId);
        assertThat(wire.eraNumber()).isEqualTo(3);
    }

    @Test
    void fullFourLinkChainPreservesHistoryWithinTwoKibibytes() {
        var links = IntStream.rangeClosed(2, 5)
                .mapToObj(era -> new ChainCompletedEvent.ChainLinkEntry(UUID.randomUUID(), UUID.randomUUID(), era))
                .toList();
        var chain = UUID.randomUUID();
        var event = new ChainCompletedEvent(UUID.randomUUID(), 5, chain, UUID.randomUUID(), links);
        var ids =
                links.stream().map(ChainCompletedEvent.ChainLinkEntry::eventId).toList();
        var state = new PublicChainState(Long.MAX_VALUE, chain, PublicChainStatus.COMPLETED, 4, ids, null);
        var wire = mapper.toWire(event, state);
        var json = JsonMapper.builder().build();
        var bytes = json.writeValueAsBytes(wire);
        assertThat(bytes).hasSizeLessThan(2048);
        assertThat(json.readValue(bytes, wire.getClass())).isEqualTo(wire);
    }

    @Test
    void toWire_chainCompleted_mapsLinksWithEras() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var firstEvent = UUID.randomUUID();
        var firstOutcome = UUID.randomUUID();
        var event = new ChainCompletedEvent(
                gameId,
                3,
                chainId,
                playerId,
                List.of(new ChainCompletedEvent.ChainLinkEntry(firstEvent, firstOutcome, 1)));

        var wire = mapper.toWire(event, null);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(3);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.links()).hasSize(1);
        assertThat(wire.links().get(0).eventId()).isEqualTo(firstEvent);
        assertThat(wire.links().get(0).outcomeId()).isEqualTo(firstOutcome);
        assertThat(wire.links().get(0).eraNumber()).isEqualTo(1);
    }

    @Test
    void toWire_chainBroken_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var paradoxId = UUID.randomUUID();
        var event = new ChainBrokenEvent(gameId, 2, chainId, playerId, paradoxId, 2);

        var wire = mapper.toWire(event, null);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.paradoxId()).isEqualTo(paradoxId);
        assertThat(wire.chainLengthAtBreak()).isEqualTo(2);
    }

    @Test
    void toWire_chainLinkInvalidated_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var invalidatedEventId = UUID.randomUUID();
        var invalidatedOutcomeId = UUID.randomUUID();
        var event = new ChainLinkInvalidatedEvent(
                gameId,
                2,
                chainId,
                playerId,
                invalidatedEventId,
                invalidatedOutcomeId,
                1,
                InvalidationCause.RESOLVED_DIFFERENTLY);

        var wire = mapper.toWire(event, null);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.invalidatedEventId()).isEqualTo(invalidatedEventId);
        assertThat(wire.invalidatedOutcomeId()).isEqualTo(invalidatedOutcomeId);
        assertThat(wire.chainLength()).isEqualTo(1);
        assertThat(wire.cause().name()).isEqualTo("RESOLVED_DIFFERENTLY");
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
    void toWire_chainProtectionArmed_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var event = new ChainProtectionArmedEvent(gameId, 2, chainId, playerId);

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
    }

    @Test
    void toWire_chainProtectionConsumed_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var protectedEventId = UUID.randomUUID();
        var protectedOutcomeId = UUID.randomUUID();
        var event =
                new ChainProtectionConsumedEvent(gameId, 2, chainId, playerId, protectedEventId, protectedOutcomeId);

        var wire = mapper.toWire(event);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.protectedEventId()).isEqualTo(protectedEventId);
        assertThat(wire.protectedOutcomeId()).isEqualTo(protectedOutcomeId);
    }

    @Test
    void toWire_chainReAnchored_mapsEveryField() {
        var gameId = UUID.randomUUID();
        var chainId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var discardedEventId = UUID.randomUUID();
        var discardedOutcomeId = UUID.randomUUID();
        var linkedEventId = UUID.randomUUID();
        var linkedOutcomeId = UUID.randomUUID();
        var event = new ChainReAnchoredEvent(
                gameId, 2, chainId, playerId, discardedEventId, discardedOutcomeId, linkedEventId, linkedOutcomeId, 2);

        var wire = mapper.toWire(event, null);

        assertThat(wire.gameId()).isEqualTo(gameId);
        assertThat(wire.eraNumber()).isEqualTo(2);
        assertThat(wire.chainId()).isEqualTo(chainId);
        assertThat(wire.playerId()).isEqualTo(playerId);
        assertThat(wire.discardedEventId()).isEqualTo(discardedEventId);
        assertThat(wire.discardedOutcomeId()).isEqualTo(discardedOutcomeId);
        assertThat(wire.linkedEventId()).isEqualTo(linkedEventId);
        assertThat(wire.linkedOutcomeId()).isEqualTo(linkedOutcomeId);
        assertThat(wire.chainLength()).isEqualTo(2);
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
