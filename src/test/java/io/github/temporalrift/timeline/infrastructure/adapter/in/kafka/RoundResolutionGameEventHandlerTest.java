package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.never;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.messaging.support.MessageBuilder;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ActionRoundClosedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.CardGrade;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.CardType;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ParadoxResolutionCardPlayedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ParadoxResolutionPassedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EraEndedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.GameEndedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.ResolutionStartedPayload;
import io.github.temporalrift.timeline.application.port.in.PassParadoxResolutionUseCase;
import io.github.temporalrift.timeline.application.port.in.PlayParadoxResolutionCardUseCase;
import io.github.temporalrift.timeline.application.port.in.ReplayRoundActionsUseCase;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.GameScope;
import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort;

@ExtendWith(MockitoExtension.class)
class RoundResolutionGameEventHandlerTest {

    private static final String ACTION_ROUND_CLOSED_EVENT_TYPE = "ActionRoundClosed";
    private static final String ACTION_ROUND_CLOSED_CONSUMER = "futureevent.action-round-closed";
    private static final String RESOLUTION_STARTED_EVENT_TYPE = "ResolutionStarted";
    private static final String RESOLUTION_STARTED_CONSUMER = "futureevent.resolution-started";
    private static final String PARADOX_RESOLUTION_CARD_PLAYED_EVENT_TYPE = "ParadoxResolutionCardPlayed";
    private static final String PARADOX_RESOLUTION_CARD_PLAYED_CONSUMER = "futureevent.paradox-resolution-card-played";
    private static final String PARADOX_RESOLUTION_PASSED_EVENT_TYPE = "ParadoxResolutionPassed";
    private static final String PARADOX_RESOLUTION_PASSED_CONSUMER = "futureevent.paradox-resolution-passed";
    private static final String ERA_ENDED_EVENT_TYPE = "EraEnded";
    private static final String ERA_ENDED_CONSUMER = "futureevent.era-ended";
    private static final String GAME_ENDED_EVENT_TYPE = "GameEnded";
    private static final String GAME_ENDED_CONSUMER = "futureevent.game-ended";
    private static final String WEAVER_SAGA_GAME_ENDED_CONSUMER = "weaverchain.game-ended";
    private static final int ERA_NUMBER = 2;
    private static final int ROUND_NUMBER = 3;

    @Mock
    ProcessedEventPort processedEvents;

    @Mock
    GameEventSkipMetrics skipMetrics;

    @Mock
    ReplayRoundActionsUseCase replayRoundActions;

    @Mock
    PlayParadoxResolutionCardUseCase playParadoxResolutionCard;

    @Mock
    PassParadoxResolutionUseCase passParadoxResolution;

    @Mock
    WeaverChainSagaUseCase weaverChainSaga;

    @Mock
    ScanEntitlementPort scanEntitlements;

    @Mock
    CascadeCarryForwardPort cascadeCarryForward;

    @Spy
    ObjectMapper objectMapper = JsonMapper.builder().findAndAddModules().build();

    @Mock
    GameScope gameScope;

    private RoundResolutionGameEventHandler consumer;

    @BeforeEach
    void setUp() {
        Mockito.lenient().when(gameScope.admits(ArgumentMatchers.any())).thenReturn(true);
        consumer = new RoundResolutionGameEventHandler(
                replayRoundActions,
                playParadoxResolutionCard,
                passParadoxResolution,
                weaverChainSaga,
                scanEntitlements,
                cascadeCarryForward,
                objectMapper,
                new GameEventIngestion(processedEvents, skipMetrics, gameScope));
    }

    @Test
    @DisplayName("ResolutionStarted matching event type — triggers resolution for the envelope's gameId/eraNumber")
    void handle_resolutionStarted_triggersResolution() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var eraNumber = 2;
        given(processedEvents.claim(eventId, RESOLUTION_STARTED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                new ResolutionStartedPayload(gameId, eraNumber), eventId, RESOLUTION_STARTED_EVENT_TYPE, 1));

        then(replayRoundActions).should().requestResolution(gameId, eraNumber);
    }

    @Test
    @DisplayName("ResolutionStarted duplicate eventId — no resolution triggered")
    void handle_resolutionStartedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, RESOLUTION_STARTED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                new ResolutionStartedPayload(UUID.randomUUID(), 1), eventId, RESOLUTION_STARTED_EVENT_TYPE, 1));

        then(replayRoundActions).should(never()).requestResolution(any(), anyInt());
    }

    @ParameterizedTest
    @ValueSource(strings = {"CardPlayed", "SpecialActionPlayed", "ActionRoundPassed", "ActivistDeclarationRecorded"})
    void individualMessagesCannotSupplyAPlan(String eventType) {
        consumer.handle(
                KafkaTestMessages.withHeaders(Map.of("gameId", UUID.randomUUID()), UUID.randomUUID(), eventType, 1));
        then(processedEvents).shouldHaveNoInteractions();
        then(replayRoundActions).shouldHaveNoInteractions();
    }

    @Test
    void closeCannotSettleAnotherGame() {
        var id = UUID.randomUUID();
        given(processedEvents.claim(id, ACTION_ROUND_CLOSED_CONSUMER)).willReturn(true);
        var close = new ActionRoundClosedPayload(UUID.randomUUID(), 1, 1, "TIMER_EXPIRED", 0);
        var message = MessageBuilder.fromMessage(
                        KafkaTestMessages.withHeaders(close, id, ACTION_ROUND_CLOSED_EVENT_TYPE, 1))
                .setHeader("gameId", UUID.randomUUID().toString())
                .build();
        assertThatThrownBy(() -> consumer.handle(message)).isInstanceOf(IllegalArgumentException.class);
        then(replayRoundActions).shouldHaveNoInteractions();
    }

    @Test
    void rejectsNullGameIdWithValidEnvelope() {
        var id = UUID.randomUUID();
        given(processedEvents.claim(id, ACTION_ROUND_CLOSED_CONSUMER)).willReturn(true);
        var close = new ActionRoundClosedPayload(null, 1, 1, "TIMER_EXPIRED", 0);
        var headers = KafkaTestMessages.withHeaders(
                new ActionRoundClosedPayload(UUID.randomUUID(), 1, 1, "TIMER_EXPIRED", 0),
                id,
                ACTION_ROUND_CLOSED_EVENT_TYPE,
                1);
        var message = MessageBuilder.<Object>withPayload(close)
                .copyHeaders(headers.getHeaders())
                .build();
        assertThatThrownBy(() -> consumer.handle(message))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid round close coordinates");
        then(replayRoundActions).shouldHaveNoInteractions();
    }

    @ParameterizedTest
    @ValueSource(strings = {"ALL_SUBMITTED", "TIMER_EXPIRED"})
    void closeCorrelatesWithThePrivatePlan(String reason) {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        given(processedEvents.claim(eventId, ACTION_ROUND_CLOSED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                new ActionRoundClosedPayload(gameId, ERA_NUMBER, ROUND_NUMBER, reason, 0),
                eventId,
                ACTION_ROUND_CLOSED_EVENT_TYPE,
                1));

        then(replayRoundActions).should().replay(gameId, ERA_NUMBER, ROUND_NUMBER);
    }

    @Test
    @DisplayName("ActionRoundClosed duplicate eventId — no replay triggered")
    void handle_actionRoundClosedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, ACTION_ROUND_CLOSED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                new ActionRoundClosedPayload(UUID.randomUUID(), 1, 1, "ALL_SUBMITTED", 3),
                eventId,
                ACTION_ROUND_CLOSED_EVENT_TYPE,
                1));

        then(replayRoundActions).should(never()).replay(any(), anyInt(), anyInt());
    }

    @Test
    @DisplayName("ParadoxResolutionCardPlayed — routed to PlayParadoxResolutionCardUseCase")
    void handle_paradoxResolutionCardPlayed_playsResolutionCard() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = new ParadoxResolutionCardPlayedPayload(
                gameId,
                ERA_NUMBER,
                playerId,
                UUID.randomUUID(),
                CardType.PUSH,
                CardGrade.II,
                targetEventId,
                targetOutcomeId);
        given(processedEvents.claim(eventId, PARADOX_RESOLUTION_CARD_PLAYED_CONSUMER))
                .willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, PARADOX_RESOLUTION_CARD_PLAYED_EVENT_TYPE, 1));

        then(playParadoxResolutionCard)
                .should()
                .play(
                        gameId,
                        ERA_NUMBER,
                        playerId,
                        "PUSH",
                        io.github.temporalrift.timeline.domain.futureevent.CardGrade.II,
                        targetEventId,
                        targetOutcomeId);
    }

    @Test
    @DisplayName("ParadoxResolutionPassed — routed to PassParadoxResolutionUseCase, never played as a card")
    void handle_paradoxResolutionPassed_passesThePhaseSlot() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var payload = new ParadoxResolutionPassedPayload(gameId, ERA_NUMBER, playerId);
        given(processedEvents.claim(eventId, PARADOX_RESOLUTION_PASSED_CONSUMER))
                .willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, PARADOX_RESOLUTION_PASSED_EVENT_TYPE, 1));

        then(passParadoxResolution).should().pass(gameId, ERA_NUMBER, playerId);
        then(playParadoxResolutionCard).should(never()).play(any(), anyInt(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("ParadoxResolutionPassed redelivered under an already-claimed eventId — passes nothing")
    void handle_paradoxResolutionPassedDuplicate_passesNothing() {
        var eventId = UUID.randomUUID();
        var payload = new ParadoxResolutionPassedPayload(UUID.randomUUID(), ERA_NUMBER, UUID.randomUUID());
        given(processedEvents.claim(eventId, PARADOX_RESOLUTION_PASSED_CONSUMER))
                .willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, PARADOX_RESOLUTION_PASSED_EVENT_TYPE, 1));

        then(passParadoxResolution).should(never()).pass(any(), anyInt(), any());
    }

    @Test
    @DisplayName("ParadoxResolutionCardPlayed with an unrecognized wire grade — claims but no resolution card played")
    void handle_paradoxResolutionCardPlayedUnknownGrade_claimsButPlaysNothing() {
        var eventId = UUID.randomUUID();
        var payload = new ParadoxResolutionCardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                CardType.PUSH,
                CardGrade.UNKNOWN,
                UUID.randomUUID(),
                UUID.randomUUID());
        given(processedEvents.claim(eventId, PARADOX_RESOLUTION_CARD_PLAYED_CONSUMER))
                .willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, PARADOX_RESOLUTION_CARD_PLAYED_EVENT_TYPE, 1));

        then(playParadoxResolutionCard).should(never()).play(any(), anyInt(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("STABILIZE with an unrecognized wire grade — still played, grade is irrelevant to it")
    void handle_paradoxResolutionStabilizeWithUnknownGrade_stillPlaysResolutionCard() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var payload = new ParadoxResolutionCardPlayedPayload(
                gameId,
                ERA_NUMBER,
                playerId,
                UUID.randomUUID(),
                CardType.STABILIZE,
                CardGrade.UNKNOWN,
                targetEventId,
                null);
        given(processedEvents.claim(eventId, PARADOX_RESOLUTION_CARD_PLAYED_CONSUMER))
                .willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, PARADOX_RESOLUTION_CARD_PLAYED_EVENT_TYPE, 1));

        then(playParadoxResolutionCard)
                .should()
                .play(gameId, ERA_NUMBER, playerId, "STABILIZE", null, targetEventId, null);
    }

    @Test
    @DisplayName("ParadoxResolutionCardPlayed duplicate eventId — no effect applied")
    void handle_paradoxResolutionCardPlayedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, PARADOX_RESOLUTION_CARD_PLAYED_CONSUMER))
                .willReturn(false);
        var payload = new ParadoxResolutionCardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                CardType.PUSH,
                CardGrade.II,
                UUID.randomUUID(),
                UUID.randomUUID());

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, PARADOX_RESOLUTION_CARD_PLAYED_EVENT_TYPE, 1));

        then(playParadoxResolutionCard).should(never()).play(any(), anyInt(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("EraEnded — deletes that game/era's SCAN entitlements")
    void handle_eraEnded_deletesEntitlementsForThatGameAndEra() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        given(processedEvents.claim(eventId, ERA_ENDED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                new EraEndedPayload(gameId, ERA_NUMBER, 0, ERA_NUMBER + 1), eventId, ERA_ENDED_EVENT_TYPE, 1));

        then(scanEntitlements).should().deleteByGameAndEra(gameId, ERA_NUMBER);
        then(scanEntitlements).should(never()).deleteByGame(any());
    }

    @Test
    @DisplayName("EraEnded duplicate eventId — no cleanup performed")
    void handle_eraEndedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, ERA_ENDED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                new EraEndedPayload(UUID.randomUUID(), 1, 0, 2), eventId, ERA_ENDED_EVENT_TYPE, 1));

        then(scanEntitlements).should(never()).deleteByGameAndEra(any(), anyInt());
    }

    @Test
    @DisplayName("GameEnded — deletes all remaining SCAN entitlements for that game")
    void handle_gameEnded_deletesAllEntitlementsForThatGame() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        given(processedEvents.claim(eventId, GAME_ENDED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                new GameEndedPayload(gameId, "COLLAPSE", List.of()), eventId, GAME_ENDED_EVENT_TYPE, 1));

        then(scanEntitlements).should().deleteByGame(gameId);
        then(scanEntitlements).should(never()).deleteByGameAndEra(any(), anyInt());
        then(cascadeCarryForward).should().deleteByGame(gameId);
    }

    @Test
    @DisplayName("GameEnded duplicate eventId — no cleanup performed")
    void handle_gameEndedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, GAME_ENDED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                new GameEndedPayload(UUID.randomUUID(), "COLLAPSE", List.of()), eventId, GAME_ENDED_EVENT_TYPE, 1));

        then(scanEntitlements).should(never()).deleteByGame(any());
        then(cascadeCarryForward).should(never()).deleteByGame(any());
    }

    @Test
    @DisplayName("GameEnded — ends every open Weaver chain in that game")
    void handle_gameEnded_endsOpenWeaverChains() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        given(processedEvents.claim(eventId, GAME_ENDED_CONSUMER)).willReturn(true);
        given(processedEvents.claim(eventId, WEAVER_SAGA_GAME_ENDED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                new GameEndedPayload(gameId, "COLLAPSE", List.of()), eventId, GAME_ENDED_EVENT_TYPE, 1));

        then(weaverChainSaga).should().endGame(gameId);
    }
}
