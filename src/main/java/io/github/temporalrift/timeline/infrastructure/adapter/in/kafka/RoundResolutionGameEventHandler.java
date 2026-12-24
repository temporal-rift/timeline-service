package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import static org.springframework.transaction.annotation.Propagation.REQUIRES_NEW;

import java.util.Set;

import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract;
import io.github.temporalrift.asyncapi.actionevents.GeneratedChannelContract.ActionRoundClosedPayload;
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
import io.github.temporalrift.timeline.domain.futureevent.CardGrade;
import io.github.temporalrift.timeline.domain.port.out.CascadeCarryForwardPort;
import io.github.temporalrift.timeline.domain.port.out.ScanEntitlementPort;

/**
 * Applies public round closes, paradox decisions and cleanup in one record transaction.
 * Invoked synchronously by {@link TimelineGameEventsKafkaConsumer} after preceding era initialization
 * and drafting transactions have committed.
 */
@Component
class RoundResolutionGameEventHandler {

    private static final GameEventIngestion.Spec MODE_SELECTED_SPEC =
            new GameEventIngestion.Spec("RoundActionModeSelected", "futureevent.action-mode", 1);
    private static final GameEventIngestion.Spec ACTION_ROUND_CLOSED_SPEC =
            new GameEventIngestion.Spec("ActionRoundClosed", "futureevent.action-round-closed", 1);
    private static final GameEventIngestion.Spec RESOLUTION_STARTED_SPEC =
            new GameEventIngestion.Spec("ResolutionStarted", "futureevent.resolution-started", 1);
    private static final GameEventIngestion.Spec PARADOX_RESOLUTION_CARD_PLAYED_SPEC =
            new GameEventIngestion.Spec("ParadoxResolutionCardPlayed", "futureevent.paradox-resolution-card-played", 1);
    private static final GameEventIngestion.Spec PARADOX_RESOLUTION_PASSED_SPEC =
            new GameEventIngestion.Spec("ParadoxResolutionPassed", "futureevent.paradox-resolution-passed", 1);
    private static final GameEventIngestion.Spec ERA_ENDED_SPEC =
            new GameEventIngestion.Spec("EraEnded", "futureevent.era-ended", 1);
    private static final GameEventIngestion.Spec GAME_ENDED_SPEC =
            new GameEventIngestion.Spec("GameEnded", "futureevent.game-ended", 1);
    private static final GameEventIngestion.Spec WEAVER_SAGA_GAME_ENDED_SPEC =
            new GameEventIngestion.Spec("GameEnded", "weaverchain.game-ended", 1);

    // Of ParadoxResolutionCardPlayed's eligible types (PUSH, SUPPRESS, STABILIZE, DETONATE), only these two
    // consult grade — STABILIZE/DETONATE must not be dropped over an unrecognized/missing wire grade.
    private static final Set<CardType> GRADE_BEARING_PARADOX_CARD_TYPES = Set.of(CardType.PUSH, CardType.SUPPRESS);

    private final ReplayRoundActionsUseCase replayRoundActions;

    private final PlayParadoxResolutionCardUseCase playParadoxResolutionCard;
    private final PassParadoxResolutionUseCase passParadoxResolution;
    private final WeaverChainSagaUseCase weaverChainSaga;
    private final ScanEntitlementPort scanEntitlements;
    private final CascadeCarryForwardPort cascadeCarryForward;
    private final ObjectMapper objectMapper;
    private final GameEventIngestion ingestion;

    RoundResolutionGameEventHandler(
            ReplayRoundActionsUseCase replayRoundActions,
            PlayParadoxResolutionCardUseCase playParadoxResolutionCard,
            PassParadoxResolutionUseCase passParadoxResolution,
            WeaverChainSagaUseCase weaverChainSaga,
            ScanEntitlementPort scanEntitlements,
            CascadeCarryForwardPort cascadeCarryForward,
            ObjectMapper objectMapper,
            GameEventIngestion ingestion) {
        this.replayRoundActions = replayRoundActions;

        this.playParadoxResolutionCard = playParadoxResolutionCard;
        this.passParadoxResolution = passParadoxResolution;
        this.weaverChainSaga = weaverChainSaga;
        this.scanEntitlements = scanEntitlements;
        this.cascadeCarryForward = cascadeCarryForward;
        this.objectMapper = objectMapper;
        this.ingestion = ingestion;
    }

    @Transactional(propagation = REQUIRES_NEW)
    public void handle(Message<Object> message) {
        acceptMode(message);
        ingestion.accept(message, ACTION_ROUND_CLOSED_SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(objectMapper, message.getPayload(), ActionRoundClosedPayload.class);
            replayRoundActions.replay(payload.gameId(), payload.eraNumber(), payload.roundNumber());
        });
        ingestion.accept(message, RESOLUTION_STARTED_SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(objectMapper, message.getPayload(), ResolutionStartedPayload.class);
            replayRoundActions.requestResolution(payload.gameId(), payload.eraNumber());
        });
        ingestion.accept(message, PARADOX_RESOLUTION_CARD_PLAYED_SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(
                    objectMapper, message.getPayload(), ParadoxResolutionCardPlayedPayload.class);
            var grade = toGrade(payload.grade());
            if (GRADE_BEARING_PARADOX_CARD_TYPES.contains(payload.cardType()) && grade == null) {
                // Unrecognized/missing grade on PUSH/SUPPRESS only — STABILIZE/DETONATE never consult
                // grade and must still be recorded.
                return;
            }
            playParadoxResolutionCard.play(
                    payload.gameId(),
                    payload.eraNumber(),
                    payload.playerId(),
                    payload.cardType().name(),
                    grade,
                    payload.targetEventId(),
                    payload.targetOutcomeId());
        });
        ingestion.accept(message, PARADOX_RESOLUTION_PASSED_SPEC).ifPresent(envelope -> {
            var payload =
                    GameEventPayloads.read(objectMapper, message.getPayload(), ParadoxResolutionPassedPayload.class);
            passParadoxResolution.pass(payload.gameId(), payload.eraNumber(), payload.playerId());
        });
        ingestion.accept(message, ERA_ENDED_SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(objectMapper, message.getPayload(), EraEndedPayload.class);
            // Runs in this same consumer group so it can never overtake the round replay that created this
            // game/era's entitlements. Idempotent: harmless on redelivery.
            replayRoundActions.retireThrough(payload.gameId(), payload.eraNumber());
            scanEntitlements.deleteByGameAndEra(payload.gameId(), payload.eraNumber());
        });
        ingestion.accept(message, GAME_ENDED_SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(objectMapper, message.getPayload(), GameEndedPayload.class);
            // A final game can end without a following EraEnded, so this removes whatever the last era left
            // behind too. Idempotent: harmless on redelivery.
            replayRoundActions.retireThrough(payload.gameId(), Integer.MAX_VALUE);
            scanEntitlements.deleteByGame(payload.gameId());
            cascadeCarryForward.deleteByGame(payload.gameId());
        });
        ingestion.accept(message, WEAVER_SAGA_GAME_ENDED_SPEC).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(objectMapper, message.getPayload(), GameEndedPayload.class);
            weaverChainSaga.endGame(payload.gameId());
        });
    }

    private void acceptMode(Message<Object> message) {
        ingestion.accept(message, MODE_SELECTED_SPEC).ifPresent(envelope -> {
            var mode = GameEventPayloads.read(
                    objectMapper, message.getPayload(), GeneratedChannelContract.RoundActionModeSelectedPayload.class);
            if (!mode.gameId().equals(envelope.gameId())) {
                throw new IllegalArgumentException("Action mode game mismatch");
            }
            if (mode.actionMode() == GeneratedChannelContract.ActionMode.TWO_SLOT) {
                replayRoundActions.selectTwoSlot(mode.gameId());
            }
        });
    }

    private static CardGrade toGrade(GeneratedChannelContract.CardGrade wireGrade) {
        if (wireGrade == null) {
            return null;
        }
        return switch (wireGrade) {
            case I -> CardGrade.I;
            case II -> CardGrade.II;
            case III -> CardGrade.III;
            case UNKNOWN -> null;
        };
    }
}
