package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Validator;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.asyncapi.roundresolutionevents.GeneratedChannelContract;
import io.github.temporalrift.asyncapi.roundresolutionevents.GeneratedChannelContract.ActionMode;
import io.github.temporalrift.asyncapi.roundresolutionevents.GeneratedChannelContract.FrozenRoundPlan;
import io.github.temporalrift.asyncapi.roundresolutionevents.GeneratedChannelContract.RoundResolutionRequestedPayload;
import io.github.temporalrift.asyncapi.roundresolutionevents.GeneratedChannelContract.RoundSlotTarget;
import io.github.temporalrift.asyncapi.roundresolutionevents.GeneratedChannelContract.Slot;
import io.github.temporalrift.timeline.application.port.in.ReplayRoundActionsUseCase;
import io.github.temporalrift.timeline.domain.futureevent.CardGrade;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ForesightMode;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;

@Component
class FrozenRoundKafkaConsumer {
    private static final GameEventIngestion.Spec REQUEST =
            new GameEventIngestion.Spec("RoundResolutionRequested", "futureevent.round-resolution", 1);
    private final GameEventIngestion ingestion;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final ReplayRoundActionsUseCase replay;

    FrozenRoundKafkaConsumer(
            GameEventIngestion ingestion, ObjectMapper mapper, Validator validator, ReplayRoundActionsUseCase replay) {
        this.ingestion = ingestion;
        this.mapper = mapper;
        this.validator = validator;
        this.replay = replay;
    }

    @Transactional
    @KafkaListener(topics = "game.round-resolution", groupId = "timeline-service.futureevent.round-resolution")
    public void handle(Message<Object> message) {
        ingestion.accept(message, REQUEST).ifPresent(envelope -> {
            var payload = GameEventPayloads.read(mapper, message.getPayload(), RoundResolutionRequestedPayload.class);
            if (!validator.validate(payload).isEmpty()
                    || payload.actionMode() != ActionMode.TWO_SLOT
                    || !payload.gameId().equals(envelope.gameId())
                    || payload.roundNumber() > 3) {
                throw new IllegalArgumentException("Invalid round resolution request");
            }
            replay.receive(new Coordinate(payload.gameId(), payload.eraNumber(), payload.roundNumber()), map(payload));
        });
    }

    private static FrozenRound map(RoundResolutionRequestedPayload payload) {
        var players = new HashSet<UUID>();
        var actions = new ArrayList<BufferedAction>();
        var cancelled = new HashSet<UUID>();
        for (var plan : payload.plans()) {
            if (plan == null) {
                throw new IllegalArgumentException("Missing frozen plan");
            }
            var player = plan.playerId();
            if (!players.add(player)
                    || (plan.declaration() != null && (plan.special() != null || payload.roundNumber() != 1))) {
                throw new IllegalArgumentException("Conflicting frozen slots");
            }
            appendActions(plan, actions);
        }
        for (RoundSlotTarget target : payload.cancelledSlots()) {
            if (target == null
                    || !players.contains(target.playerId())
                    || (target.slot() != Slot.CARD && target.slot() != Slot.SPECIAL)) {
                throw new IllegalArgumentException("Invalid cancellation target");
            }
            cancelled.add(slotId(target.playerId(), target.slot()));
        }
        return new FrozenRound(actions, cancelled);
    }

    private static void appendActions(FrozenRoundPlan plan, List<BufferedAction> actions) {
        var player = plan.playerId();
        var card = plan.card();
        var special = plan.special();
        var declaration = plan.declaration();
        if ((card != null
                        && (card.cardType() == GeneratedChannelContract.CardType.UNKNOWN
                                || card.grade() == GeneratedChannelContract.CardGrade.UNKNOWN))
                || (special != null && special.specialAction() == GeneratedChannelContract.SpecialAction.UNKNOWN)
                || (declaration != null && declaration.mode() == GeneratedChannelContract.Mode.UNKNOWN)) {
            throw new IllegalArgumentException("Unrecognized frozen action");
        }
        if (card != null) {
            actions.add(new BufferedAction(
                    ActionKind.CARD_PLAYED,
                    card.cardType().name(),
                    null,
                    player,
                    card.cardInstanceId(),
                    card.targetEventId(),
                    card.targetEventIds(),
                    card.sourceOutcomeId(),
                    card.targetOutcomeId(),
                    card.targetPlayerId(),
                    null,
                    CardGrade.valueOf(card.grade().name()),
                    slotId(player, Slot.CARD)));
        }
        if (special != null) {
            validateForesight(special);
            actions.add(new BufferedAction(
                    ActionKind.SPECIAL_ACTION_PLAYED,
                    null,
                    special.specialAction().name(),
                    player,
                    null,
                    special.targetEventId(),
                    null,
                    null,
                    special.targetOutcomeId(),
                    special.targetPlayerId(),
                    null,
                    null,
                    slotId(player, Slot.SPECIAL),
                    special.foresightMode() == null
                            ? null
                            : ForesightMode.valueOf(special.foresightMode().name()),
                    special.reservation() == null
                            ? null
                            : new Reservation(
                                    special.reservation().catalogEventId(),
                                    special.reservation().outcomeIndex())));
        }
        if (declaration != null) {
            actions.add(new BufferedAction(
                    ActionKind.SPECIAL_ACTION_PLAYED,
                    null,
                    declaration.mode().name(),
                    player,
                    null,
                    declaration.targetEventId(),
                    null,
                    null,
                    declaration.targetOutcomeId(),
                    null,
                    null,
                    null,
                    slotId(player, Slot.SPECIAL)));
        }
    }

    private static void validateForesight(GeneratedChannelContract.RoundPlanSpecial special) {
        var mode = special.foresightMode();
        if (mode == null && special.reservation() == null) {
            return;
        }
        if (special.specialAction() != GeneratedChannelContract.SpecialAction.FORESIGHT
                || mode == null
                || mode == GeneratedChannelContract.ForesightMode.UNKNOWN) {
            throw new IllegalArgumentException("Invalid Foresight intent");
        }
        boolean writes = mode == GeneratedChannelContract.ForesightMode.WRITE
                || mode == GeneratedChannelContract.ForesightMode.WRITE_AND_PREVIEW;
        if (writes != (special.targetEventId() != null)
                || writes != (special.targetOutcomeId() != null)
                || (mode == GeneratedChannelContract.ForesightMode.RESERVE) != (special.reservation() != null)) {
            throw new IllegalArgumentException("Invalid Foresight coordinates");
        }
    }

    // Replay correlates effects within one round. The two slots share a transport envelope.
    private static UUID slotId(UUID player, Slot slot) {
        return UUID.nameUUIDFromBytes((player + "/" + slot).getBytes(StandardCharsets.UTF_8));
    }
}
