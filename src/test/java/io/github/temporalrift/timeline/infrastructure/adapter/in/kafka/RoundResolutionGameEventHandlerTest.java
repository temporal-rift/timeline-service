package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ActionRoundClosedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ActivistDeclarationMode;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ActivistDeclarationRecordedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.CardGrade;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.CardPlayedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.CardType;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ParadoxResolutionCardPlayedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ParadoxResolutionPassedPayload;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.SpecialAction;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.SpecialActionPlayedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.EraEndedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.GameEndedPayload;
import io.github.temporalrift.asyncapi.sessionevents.GeneratedChannelContract.ResolutionStartedPayload;
import io.github.temporalrift.timeline.application.port.in.PassParadoxResolutionUseCase;
import io.github.temporalrift.timeline.application.port.in.PlayParadoxResolutionCardUseCase;
import io.github.temporalrift.timeline.application.port.in.ReplayRoundActionsUseCase;
import io.github.temporalrift.timeline.application.port.in.ResolveEraUseCase;
import io.github.temporalrift.timeline.application.port.in.WeaverChainSagaUseCase;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.GameScope;
import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort;

@ExtendWith(MockitoExtension.class)
class RoundResolutionGameEventHandlerTest {

    private static final String CARD_PLAYED_EVENT_TYPE = "CardPlayed";
    private static final String CARD_PLAYED_CONSUMER = "futureevent.card-played";
    private static final String SPECIAL_ACTION_PLAYED_EVENT_TYPE = "SpecialActionPlayed";
    private static final String SPECIAL_ACTION_PLAYED_CONSUMER = "futureevent.special-action-played";
    private static final String ACTION_ROUND_CLOSED_EVENT_TYPE = "ActionRoundClosed";
    private static final String ACTION_ROUND_CLOSED_CONSUMER = "futureevent.action-round-closed";
    private static final String RESOLUTION_STARTED_EVENT_TYPE = "ResolutionStarted";
    private static final String RESOLUTION_STARTED_CONSUMER = "futureevent.resolution-started";
    private static final String PARADOX_RESOLUTION_CARD_PLAYED_EVENT_TYPE = "ParadoxResolutionCardPlayed";
    private static final String PARADOX_RESOLUTION_CARD_PLAYED_CONSUMER = "futureevent.paradox-resolution-card-played";
    private static final String PARADOX_RESOLUTION_PASSED_EVENT_TYPE = "ParadoxResolutionPassed";
    private static final String PARADOX_RESOLUTION_PASSED_CONSUMER = "futureevent.paradox-resolution-passed";
    private static final String ACTIVIST_DECLARATION_RECORDED_EVENT_TYPE = "ActivistDeclarationRecorded";
    private static final String ACTIVIST_DECLARATION_RECORDED_CONSUMER = "futureevent.activist-declaration-recorded";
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
    RoundActionBufferPort buffer;

    @Mock
    ReplayRoundActionsUseCase replayRoundActions;

    @Mock
    ResolveEraUseCase resolveEra;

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
                buffer,
                replayRoundActions,
                resolveEra,
                playParadoxResolutionCard,
                passParadoxResolution,
                weaverChainSaga,
                scanEntitlements,
                cascadeCarryForward,
                objectMapper,
                new GameEventIngestion(processedEvents, skipMetrics, gameScope));
    }

    @Test
    @DisplayName("PUSH — buffered with its source/target outcomes, not applied directly")
    void handle_push_buffersAction() {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = cardPlayed(targetEventId, CardType.PUSH, null, targetOutcomeId);
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.kind()).isEqualTo(ActionKind.CARD_PLAYED);
        assertThat(action.cardType()).isEqualTo("PUSH");
        assertThat(action.grade()).isEqualTo(io.github.temporalrift.timeline.domain.futureevent.CardGrade.II);
        assertThat(action.targetEventId()).isEqualTo(targetEventId);
        assertThat(action.targetOutcomeId()).isEqualTo(targetOutcomeId);
        assertThat(action.playerId()).isEqualTo(payload.playerId());
        assertThat(action.envelopeEventId()).isEqualTo(eventId);
        then(replayRoundActions).should(never()).replay(any(), anyInt(), anyInt());
    }

    @Test
    @DisplayName("CardPlayed with grade I — buffered with that grade")
    void handle_gradeI_buffersWithThatGrade() {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = new CardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                ROUND_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                CardType.PUSH,
                CardGrade.I,
                targetEventId,
                null,
                null,
                null,
                null,
                targetOutcomeId,
                null);
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getValue().grade())
                .isEqualTo(io.github.temporalrift.timeline.domain.futureevent.CardGrade.I);
    }

    @Test
    @DisplayName("NULLIFY with an unrecognized wire grade — still buffered, grade is irrelevant to it")
    void handle_nonGradeBearingCardTypeWithUnknownGrade_stillBuffersAction() {
        var eventId = UUID.randomUUID();
        var payload = new CardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                ROUND_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                CardType.NULLIFY,
                CardGrade.UNKNOWN,
                null,
                null,
                null,
                List.of(UUID.randomUUID()),
                null,
                null,
                null);
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getValue().cardType()).isEqualTo("NULLIFY");
    }

    @Test
    @DisplayName("player-targeted modifiers — targetPlayerId reaches the round buffer")
    void handle_playerTargetedModifiers_buffersTargetPlayerId() {
        var targetPlayerId = UUID.randomUUID();
        for (var cardType : new CardType[] {CardType.REDIRECT, CardType.AMPLIFY}) {
            var eventId = UUID.randomUUID();
            var payload = new CardPlayedPayload(
                    UUID.randomUUID(),
                    ERA_NUMBER,
                    ROUND_NUMBER,
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    cardType,
                    CardGrade.II,
                    null,
                    null,
                    targetPlayerId,
                    null,
                    null,
                    null,
                    null);
            given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

            consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));
        }

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        verify(buffer, times(2)).save(any(), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getAllValues())
                .extracting(BufferedAction::targetPlayerId)
                .containsExactly(targetPlayerId, targetPlayerId);
    }

    @Test
    void handle_nullifyTargetLists_preservesEveryPlayerTarget() {
        var firstTarget = UUID.randomUUID();
        var secondTarget = UUID.randomUUID();
        var selections = List.of(List.of(firstTarget), List.of(firstTarget, secondTarget));
        for (var targets : selections) {
            var eventId = UUID.randomUUID();
            var payload = new CardPlayedPayload(
                    UUID.randomUUID(),
                    ERA_NUMBER,
                    ROUND_NUMBER,
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    CardType.NULLIFY,
                    targets.size() == 1 ? CardGrade.I : CardGrade.II,
                    null,
                    null,
                    null,
                    targets,
                    null,
                    null,
                    null);
            given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

            consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));
        }

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        verify(buffer, times(2)).save(any(), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getAllValues())
                .extracting(BufferedAction::targetPlayerIds)
                .containsExactlyElementsOf(selections);
        assertThat(actionCaptor.getAllValues())
                .extracting(BufferedAction::targetPlayerId)
                .containsOnlyNulls();
    }

    @Test
    @DisplayName("CardPlayed with an unrecognized wire grade — claims but buffers nothing")
    void handle_unknownGrade_claimsButBuffersNothing() {
        var eventId = UUID.randomUUID();
        var payload = new CardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                ROUND_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                CardType.PUSH,
                CardGrade.UNKNOWN,
                UUID.randomUUID(),
                null,
                null,
                null,
                null,
                UUID.randomUUID(),
                null);
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
    }

    @Test
    @DisplayName("SWING — buffered with both source and target outcomes")
    void handle_swing_buffersBothOutcomes() {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var sourceOutcomeId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = cardPlayed(targetEventId, CardType.SWING, sourceOutcomeId, targetOutcomeId);
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getValue().sourceOutcomeId()).isEqualTo(sourceOutcomeId);
        assertThat(actionCaptor.getValue().targetOutcomeId()).isEqualTo(targetOutcomeId);
    }

    @Test
    @DisplayName("every known CardPlayed type is buffered, not just shifters")
    void handle_everyKnownCardType_buffersAction() {
        for (var cardType : new CardType[] {
            CardType.AMPLIFY,
            CardType.NULLIFY,
            CardType.REDIRECT,
            CardType.STALL,
            CardType.COLLIDE,
            CardType.INTERCEPT,
            CardType.SCAN,
            CardType.TRACE,
            CardType.DECOY,
            CardType.JAM
        }) {
            var eventId = UUID.randomUUID();
            var payload = cardPlayed(UUID.randomUUID(), cardType, UUID.randomUUID(), UUID.randomUUID());
            given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

            consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

            then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), any());
        }
    }

    @Test
    @DisplayName("DECOY without any target — buffered with null targets, no failure on the missing target")
    void handle_targetlessDecoyWithDisguise_buffersWithNullTargets() {
        // Since action-event 6, a DECOY CardPlayed carries only disguiseCategory and no target of any kind.
        // The wire shape is built as a raw map so no target key is present at all, exactly as produced.
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        Map<String, Object> payload = new HashMap<>();
        payload.put("gameId", gameId);
        payload.put("eraNumber", ERA_NUMBER);
        payload.put("roundNumber", ROUND_NUMBER);
        payload.put("playerId", UUID.randomUUID());
        payload.put("cardInstanceId", UUID.randomUUID());
        payload.put("cardType", "DECOY");
        payload.put("grade", "II");
        payload.put("disguiseCategory", "INFORMATION");
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(gameId), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.kind()).isEqualTo(ActionKind.CARD_PLAYED);
        assertThat(action.cardType()).isEqualTo("DECOY");
        assertThat(action.targetEventId()).isNull();
        assertThat(action.targetEventIds()).isEmpty();
        assertThat(action.sourceOutcomeId()).isNull();
        assertThat(action.targetOutcomeId()).isNull();
        assertThat(action.targetPlayerId()).isNull();
    }

    @Test
    @DisplayName("null card type — claims the event but buffers nothing, no NullPointerException")
    void handle_nullCardType_claimsButBuffersNothing() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                cardPlayed(UUID.randomUUID(), null, null, UUID.randomUUID()), eventId, CARD_PLAYED_EVENT_TYPE, 1));

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
    }

    @Test
    @DisplayName("CardPlayed duplicate eventId — nothing buffered")
    void handle_cardPlayedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                cardPlayed(UUID.randomUUID(), CardType.PUSH, null, UUID.randomUUID()),
                eventId,
                CARD_PLAYED_EVENT_TYPE,
                1));

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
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

        then(resolveEra).should().resolve(gameId, eraNumber);
    }

    @Test
    @DisplayName("ResolutionStarted duplicate eventId — no resolution triggered")
    void handle_resolutionStartedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, RESOLUTION_STARTED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                new ResolutionStartedPayload(UUID.randomUUID(), 1), eventId, RESOLUTION_STARTED_EVENT_TYPE, 1));

        then(resolveEra).should(never()).resolve(any(), anyInt());
    }

    @Test
    @DisplayName("unrelated event type — ignored, nothing buffered or resolved")
    void handle_unrelatedEventType_ignored() {
        consumer.handle(KafkaTestMessages.withHeaders(
                cardPlayed(UUID.randomUUID(), CardType.PUSH, null, UUID.randomUUID()),
                UUID.randomUUID(),
                "EraStarted",
                1));

        then(processedEvents).should(never()).claim(any(), any());
        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
        then(resolveEra).should(never()).resolve(any(), anyInt());
    }

    @Test
    @DisplayName("CardPlayed then ResolutionStarted on the same consumer instance apply in that order")
    void handle_cardPlayedThenResolutionStarted_buffersBeforeResolving() {
        var cardEventId = UUID.randomUUID();
        var resolutionEventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        given(processedEvents.claim(cardEventId, CARD_PLAYED_CONSUMER)).willReturn(true);
        given(processedEvents.claim(resolutionEventId, RESOLUTION_STARTED_CONSUMER))
                .willReturn(true);

        // A single consumer instance processing records sequentially, one KafkaListener invocation at a
        // time — this is what actually prevents the cross-consumer-group race:
        // there is no second thread/group that could observe pre-buffer state.
        consumer.handle(KafkaTestMessages.withHeaders(
                cardPlayed(targetEventId, CardType.PUSH, null, targetOutcomeId),
                cardEventId,
                CARD_PLAYED_EVENT_TYPE,
                1));
        consumer.handle(KafkaTestMessages.withHeaders(
                new ResolutionStartedPayload(gameId, 1), resolutionEventId, RESOLUTION_STARTED_EVENT_TYPE, 1));

        var order = inOrder(buffer, resolveEra);
        order.verify(buffer).save(any(), anyInt(), anyInt(), any());
        order.verify(resolveEra).resolve(gameId, 1);
    }

    @Test
    @DisplayName("SEAL — buffered as a SpecialActionPlayed action")
    void handle_seal_buffersSpecialAction() {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = specialActionPlayed(SpecialAction.SEAL, targetEventId, targetOutcomeId, null);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.kind()).isEqualTo(ActionKind.SPECIAL_ACTION_PLAYED);
        assertThat(action.specialAction()).isEqualTo("SEAL");
        assertThat(action.targetEventId()).isEqualTo(targetEventId);
        assertThat(action.targetOutcomeId()).isEqualTo(targetOutcomeId);
    }

    @Test
    @DisplayName("CORRUPT — buffered with the target player, no event/outcome required")
    void handle_corrupt_buffersTargetPlayer() {
        var eventId = UUID.randomUUID();
        var targetPlayerId = UUID.randomUUID();
        var payload = specialActionPlayed(SpecialAction.CORRUPT, null, null, targetPlayerId);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getValue().targetPlayerId()).isEqualTo(targetPlayerId);
    }

    @Test
    @DisplayName("MIMIC — buffered as a SpecialActionPlayed action, event-targeting like SEAL")
    void handle_mimic_buffersSpecialAction() {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = specialActionPlayed(SpecialAction.MIMIC, targetEventId, targetOutcomeId, null);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.kind()).isEqualTo(ActionKind.SPECIAL_ACTION_PLAYED);
        assertThat(action.specialAction()).isEqualTo("MIMIC");
        assertThat(action.targetEventId()).isEqualTo(targetEventId);
        assertThat(action.targetOutcomeId()).isEqualTo(targetOutcomeId);
    }

    @Test
    @DisplayName("FORESIGHT — buffered with its target event and outcome, which it writes")
    void handle_foresight_buffersWrittenTarget() {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = specialActionPlayed(SpecialAction.FORESIGHT, targetEventId, targetOutcomeId, null);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.kind()).isEqualTo(ActionKind.SPECIAL_ACTION_PLAYED);
        assertThat(action.specialAction()).isEqualTo("FORESIGHT");
        assertThat(action.targetEventId()).isEqualTo(targetEventId);
        assertThat(action.targetOutcomeId()).isEqualTo(targetOutcomeId);
    }

    @Test
    @DisplayName("permanent no-op specialActions — claimed but buffer nothing")
    void handle_permanentNoOpSpecialActions_buffersNothing() {
        // FULFILLMENT/REWRITE/OBSCURE/EXPOSE have no effect in replay by design; RALLY/MOMENTUM
        // are handled only via the separate ActivistDeclarationRecorded consumer, never via this event.
        for (var specialAction : new SpecialAction[] {
            SpecialAction.FULFILLMENT,
            SpecialAction.REWRITE,
            SpecialAction.OBSCURE,
            SpecialAction.EXPOSE,
            SpecialAction.RALLY,
            SpecialAction.MOMENTUM
        }) {
            var eventId = UUID.randomUUID();
            var payload = specialActionPlayed(specialAction, UUID.randomUUID(), UUID.randomUUID(), null);
            given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER))
                    .willReturn(true);

            consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

            then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
        }
    }

    @Test
    @DisplayName("unsupported specialAction — claimed but buffers nothing")
    void handle_unsupportedSpecialAction_buffersNothing() {
        var eventId = UUID.randomUUID();
        var payload = specialActionPlayed(SpecialAction.REWRITE, UUID.randomUUID(), UUID.randomUUID(), null);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
    }

    @Test
    @DisplayName("SpecialActionPlayed duplicate eventId — nothing buffered")
    void handle_specialActionPlayedDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                specialActionPlayed(SpecialAction.SEAL, UUID.randomUUID(), UUID.randomUUID(), null),
                eventId,
                SPECIAL_ACTION_PLAYED_EVENT_TYPE,
                1));

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
    }

    @Test
    @DisplayName("ActionRoundClosed — triggers the round's replay")
    void handle_actionRoundClosed_triggersReplay() {
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        given(processedEvents.claim(eventId, ACTION_ROUND_CLOSED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(
                new ActionRoundClosedPayload(gameId, ERA_NUMBER, ROUND_NUMBER, "ALL_SUBMITTED", 3),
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

    @ParameterizedTest
    @EnumSource(
            value = ActivistDeclarationMode.class,
            names = {"RALLY", "MOMENTUM"})
    @DisplayName("ActivistDeclarationRecorded — buffered into round 1 as the declarer's special action")
    void handle_activistDeclaration_buffersIntoRoundOne(ActivistDeclarationMode mode) {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = activistDeclarationRecorded(mode, targetEventId, targetOutcomeId);
        given(processedEvents.claim(eventId, ACTIVIST_DECLARATION_RECORDED_CONSUMER))
                .willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, ACTIVIST_DECLARATION_RECORDED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(1), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.kind()).isEqualTo(ActionKind.SPECIAL_ACTION_PLAYED);
        assertThat(action.specialAction()).isEqualTo(mode.name());
        assertThat(action.playerId()).isEqualTo(payload.playerId());
        assertThat(action.targetEventId()).isEqualTo(targetEventId);
        assertThat(action.targetOutcomeId()).isEqualTo(targetOutcomeId);
        assertThat(action.envelopeEventId()).isEqualTo(eventId);
    }

    @Test
    @DisplayName("ActivistDeclarationRecorded duplicate eventId — nothing buffered or applied")
    void handle_activistDeclarationDuplicateEventId_ignored() {
        var eventId = UUID.randomUUID();
        given(processedEvents.claim(eventId, ACTIVIST_DECLARATION_RECORDED_CONSUMER))
                .willReturn(false);

        consumer.handle(KafkaTestMessages.withHeaders(
                activistDeclarationRecorded(ActivistDeclarationMode.RALLY, UUID.randomUUID(), UUID.randomUUID()),
                eventId,
                ACTIVIST_DECLARATION_RECORDED_EVENT_TYPE,
                1));

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
    }

    @Test
    @DisplayName("CardPlayed SCAN list-mode — buffered with the target event list, not the scalar target")
    void handle_scanListMode_buffersTargetEventIds() {
        var eventId = UUID.randomUUID();
        var event1 = UUID.randomUUID();
        var event2 = UUID.randomUUID();
        var payload = new CardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                ROUND_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                CardType.SCAN,
                CardGrade.II,
                null,
                List.of(event1, event2),
                null,
                null,
                null,
                null,
                null);
        given(processedEvents.claim(eventId, CARD_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, CARD_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.cardType()).isEqualTo("SCAN");
        assertThat(action.targetEventIds()).containsExactly(event1, event2);
        assertThat(action.targetEventId()).isNull();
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

    @ParameterizedTest
    @EnumSource(
            value = SpecialAction.class,
            names = {"THREAD", "TAPESTRY", "REWEAVE"})
    @DisplayName("Weaver special — buffered for round replay, never dispatched to the saga on consumption")
    void handle_weaverSpecial_buffersForReplay(SpecialAction specialAction) {
        var eventId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var targetOutcomeId = UUID.randomUUID();
        var payload = specialActionPlayed(specialAction, targetEventId, targetOutcomeId, null);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(payload.gameId()), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        var action = actionCaptor.getValue();
        assertThat(action.specialAction()).isEqualTo(specialAction.name());
        assertThat(action.playerId()).isEqualTo(payload.playerId());
        assertThat(action.targetEventId()).isEqualTo(targetEventId);
        assertThat(action.targetOutcomeId()).isEqualTo(targetOutcomeId);
        then(weaverChainSaga).shouldHaveNoInteractions();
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

    @Test
    @DisplayName("player-targeted special with null event targets — buffers without deserialization failure")
    void handle_playerTargetedSpecialWithNullEventTargets_buffersPlayerTarget() {
        // game-service legitimately publishes CORRUPT with null targetEventId/targetOutcomeId; the
        // generated payload type marks both required, so the consumer reads a lenient shape instead.
        var eventId = UUID.randomUUID();
        var gameId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        var targetPlayerId = UUID.randomUUID();
        var payload = new HashMap<String, Object>();
        payload.put("gameId", gameId);
        payload.put("eraNumber", ERA_NUMBER);
        payload.put("roundNumber", ROUND_NUMBER);
        payload.put("playerId", playerId);
        payload.put("faction", "ERASERS");
        payload.put("specialAction", "CORRUPT");
        payload.put("targetEventId", null);
        payload.put("targetOutcomeId", null);
        payload.put("targetPlayerId", targetPlayerId);
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        consumer.handle(KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1));

        var actionCaptor = ArgumentCaptor.forClass(BufferedAction.class);
        then(buffer).should().save(eq(gameId), eq(ERA_NUMBER), eq(ROUND_NUMBER), actionCaptor.capture());
        assertThat(actionCaptor.getValue().targetPlayerId()).isEqualTo(targetPlayerId);
    }

    @Test
    @DisplayName("special missing identity coordinates — fails loud without buffering or saga effects")
    void handle_specialMissingGameId_throwsWithoutSideEffects() {
        var eventId = UUID.randomUUID();
        Map<String, Object> payload = new HashMap<>();
        payload.put("gameId", null);
        payload.put("eraNumber", ERA_NUMBER);
        payload.put("roundNumber", ROUND_NUMBER);
        payload.put("playerId", UUID.randomUUID());
        payload.put("faction", "ERASERS");
        payload.put("specialAction", "CORRUPT");
        payload.put("targetEventId", null);
        payload.put("targetOutcomeId", null);
        payload.put("targetPlayerId", UUID.randomUUID());
        given(processedEvents.claim(eventId, SPECIAL_ACTION_PLAYED_CONSUMER)).willReturn(true);

        var message = KafkaTestMessages.withHeaders(payload, eventId, SPECIAL_ACTION_PLAYED_EVENT_TYPE, 1);
        assertThatThrownBy(() -> consumer.handle(message)).isInstanceOf(NullPointerException.class);

        then(buffer).should(never()).save(any(), anyInt(), anyInt(), any());
        then(weaverChainSaga).shouldHaveNoInteractions();
    }

    private static ActivistDeclarationRecordedPayload activistDeclarationRecorded(
            ActivistDeclarationMode mode, UUID targetEventId, UUID targetOutcomeId) {
        return new ActivistDeclarationRecordedPayload(
                UUID.randomUUID(), ERA_NUMBER, 1, UUID.randomUUID(), mode, targetEventId, targetOutcomeId, null, null);
    }

    private static SpecialActionPlayedPayload specialActionPlayed(
            SpecialAction specialAction, UUID targetEventId, UUID targetOutcomeId, UUID targetPlayerId) {
        return specialActionPlayed(specialAction, null, null, targetEventId, targetOutcomeId, targetPlayerId);
    }

    private static SpecialActionPlayedPayload specialActionPlayed(
            SpecialAction specialAction,
            UUID sourceEventId,
            UUID sourceOutcomeId,
            UUID targetEventId,
            UUID targetOutcomeId,
            UUID targetPlayerId) {
        return new SpecialActionPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                ROUND_NUMBER,
                UUID.randomUUID(),
                null,
                specialAction,
                sourceEventId,
                sourceOutcomeId,
                targetEventId,
                targetOutcomeId,
                targetPlayerId);
    }

    private static CardPlayedPayload cardPlayed(
            UUID targetEventId, CardType cardType, UUID sourceOutcomeId, UUID targetOutcomeId) {
        return new CardPlayedPayload(
                UUID.randomUUID(),
                ERA_NUMBER,
                ROUND_NUMBER,
                UUID.randomUUID(),
                UUID.randomUUID(),
                cardType,
                CardGrade.II,
                targetEventId,
                null,
                null,
                null,
                sourceOutcomeId,
                targetOutcomeId,
                null);
    }
}
