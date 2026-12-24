package io.github.temporalrift.timeline.infrastructure.adapter.in.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.springframework.messaging.support.MessageBuilder;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.application.port.in.ReplayRoundActionsUseCase;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.ForesightMode;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.SlotTarget;

class FrozenRoundKafkaConsumerTest {
    private static final ValidatorFactory VALIDATORS = Validation.buildDefaultValidatorFactory();
    private final UUID game = UUID.randomUUID();
    private final UUID player = UUID.randomUUID();
    private final Map<String, Object> declaration =
            Map.of("mode", "MOMENTUM", "targetEventId", UUID.randomUUID(), "targetOutcomeId", UUID.randomUUID());
    private final Map<String, Object> card =
            Map.of("cardInstanceId", UUID.randomUUID(), "cardType", "PUSH", "grade", "I");
    private final GameEventIngestion ingestion = mock(GameEventIngestion.class);
    private final ReplayRoundActionsUseCase replay = mock(ReplayRoundActionsUseCase.class);
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final FrozenRoundKafkaConsumer consumer =
            new FrozenRoundKafkaConsumer(ingestion, mapper, VALIDATORS.getValidator(), replay);

    @AfterAll
    static void closeFactory() {
        VALIDATORS.close();
    }

    @Test
    void cancellationTargetsOnlyTheDeclarationSlot() {
        var request = targetedDeclaration();
        request.put("cancelledSlots", List.of(Map.of("playerId", player, "slot", "SPECIAL")));
        deliver(request);
        var capture = ArgumentCaptor.forClass(FrozenRound.class);
        verify(replay).receive(eq(new Coordinate(game, 1, 1)), capture.capture());
        var round = capture.getValue();
        assertThat(round.actions()).hasSize(3);
        assertThat(round.actions().getFirst().nullifyTargets())
                .containsExactly(new SlotTarget(player, ActionKind.SPECIAL_ACTION_PLAYED));
        var first = round.actions().get(1);
        var last = round.actions().getLast();
        assertThat(first.cardType()).isEqualTo("PUSH");
        assertThat(last.specialAction()).isEqualTo("MOMENTUM");
        assertThat(round.cancelled()).containsExactly(last.envelopeEventId()).doesNotContain(first.envelopeEventId());
    }

    private HashMap<String, Object> targetedDeclaration() {
        var request = request();
        request.put(
                "plans",
                List.of(
                        nullify(UUID.randomUUID(), player, "SPECIAL"),
                        Map.of("playerId", player, "card", card, "declaration", declaration)));
        return request;
    }

    private static Map<String, Object> nullify(UUID actor, UUID target, String slot) {
        return Map.of(
                "playerId",
                actor,
                "card",
                Map.of(
                        "cardInstanceId",
                        UUID.randomUUID(),
                        "cardType",
                        "NULLIFY",
                        "grade",
                        "I",
                        "nullifyTargets",
                        List.of(Map.of("playerId", target, "slot", slot))));
    }

    @Test
    void rejectsMissingSpuriousAndWrongSlotCancellations() {
        var request = targetedDeclaration();
        reject(request);
        request.put("cancelledSlots", List.of(Map.of("playerId", player, "slot", "CARD")));
        reject(request);
        request.put("plans", List.of(Map.of("playerId", player, "card", card)));
        reject(request);
    }

    @Test
    void rejectsMissingOrMisplacedNullifyTargetsEvenWithAnEmptyMask() {
        var malformed = new HashMap<>(card);
        malformed.put("cardType", "NULLIFY");
        reject("plans", List.of(Map.of("playerId", player, "card", malformed)));
        malformed.put("nullifyTargets", java.util.Collections.singletonList(null));
        reject("plans", List.of(Map.of("playerId", player, "card", malformed)));
        malformed.put("nullifyTargets", List.of(Map.of("playerId", player, "slot", "OTHER")));
        reject("plans", List.of(Map.of("playerId", player, "card", malformed)));
        malformed.put("cardType", "PUSH");
        malformed.put("nullifyTargets", List.of(Map.of("playerId", player, "slot", "SPECIAL")));
        reject("plans", List.of(Map.of("playerId", player, "card", malformed)));
    }

    @Test
    void rejectsDuplicateEntriesEvenWhenTheDistinctMaskMatches() {
        var request = targetedDeclaration();
        var target = Map.of("playerId", player, "slot", "SPECIAL");
        request.put("cancelledSlots", List.of(target, target));
        reject(request);
    }

    @Test
    void mutualNullifyStillCancelsBothCards() {
        var other = UUID.randomUUID();
        var request = request();
        request.put("plans", List.of(nullify(player, other, "CARD"), nullify(other, player, "CARD")));
        request.put(
                "cancelledSlots",
                List.of(Map.of("playerId", player, "slot", "CARD"), Map.of("playerId", other, "slot", "CARD")));
        deliver(request);
        var capture = ArgumentCaptor.forClass(FrozenRound.class);
        verify(replay).receive(eq(new Coordinate(game, 1, 1)), capture.capture());
        assertThat(capture.getValue().cancelled()).hasSize(2);
    }

    @Test
    void emptySlotSelectionIsRetainedWithoutCancellingAnything() {
        var request = request();
        request.put("plans", List.of(nullify(UUID.randomUUID(), player, "CARD"), Map.of("playerId", player)));
        deliver(request);
        var capture = ArgumentCaptor.forClass(FrozenRound.class);
        verify(replay).receive(eq(new Coordinate(game, 1, 1)), capture.capture());
        assertThat(capture.getValue().cancelled()).isEmpty();
        assertThat(capture.getValue().actions().getFirst().nullifyTargets())
                .containsExactly(new SlotTarget(player, ActionKind.CARD_PLAYED));
    }

    @ParameterizedTest
    @CsvSource({"0,1", "-1,1", "1,0", "1,-1", "1,4"})
    void rejectsInvalidCoordinates(int era, int round) {
        var request = request();
        request.put("eraNumber", era);
        request.put("roundNumber", round);
        reject(request);
    }

    @Test
    void rejectsForeignForesightMetadataAndConflictingCoordinates() {
        var special = new HashMap<String, Object>();
        special.put("specialAction", "ANNIHILATE");
        special.put("targetEventId", UUID.randomUUID());
        special.put("targetOutcomeId", UUID.randomUUID());
        special.put("foresightMode", "PREVIEW_ONLY");
        reject("plans", List.of(Map.of("playerId", player, "special", special)));
        special.put("specialAction", "FORESIGHT");
        reject("plans", List.of(Map.of("playerId", player, "special", special)));
    }

    @Test
    void acceptsWritingAndReservationOnlyWithTheirOwnCoordinates() {
        var catalog = UUID.randomUUID();
        var write = Map.of(
                "specialAction",
                "FORESIGHT",
                "foresightMode",
                "WRITE",
                "targetEventId",
                UUID.randomUUID(),
                "targetOutcomeId",
                UUID.randomUUID());
        var reserve = Map.of(
                "specialAction",
                "FORESIGHT",
                "foresightMode",
                "RESERVE",
                "reservation",
                Map.of("catalogEventId", catalog, "outcomeIndex", 1));
        var input = request();
        input.put("roundNumber", 2);
        input.put(
                "plans",
                List.of(
                        Map.of("playerId", player, "special", write),
                        Map.of("playerId", UUID.randomUUID(), "special", reserve)));
        deliver(input);
        var capture = ArgumentCaptor.forClass(FrozenRound.class);
        verify(replay).receive(eq(new Coordinate(game, 1, 2)), capture.capture());
        var actions = capture.getValue().actions();
        assertThat(actions.getFirst().targetOutcomeId()).isEqualTo(write.get("targetOutcomeId"));
        assertThat(actions.getFirst().foresightMode()).isEqualTo(ForesightMode.WRITE);
        assertThat(actions.getFirst().reservation()).isNull();
        assertThat(actions.getLast().targetOutcomeId()).isNull();
        assertThat(actions.getLast().foresightMode()).isEqualTo(ForesightMode.RESERVE);
        assertThat(actions.getLast().reservation()).isEqualTo(new Reservation(catalog, 1));
    }

    @Test
    void rejectsMalformedPlansBeforeReplay() {
        var plan = Map.of("playerId", player);
        reject("plans", List.of(plan, plan));
        reject(
                "plans",
                List.of(Map.of(
                        "playerId", player, "declaration", declaration, "special", Map.of("specialAction", "SEAL"))));
        var late = request();
        late.put("roundNumber", 2);
        late.put("plans", List.of(Map.of("playerId", player, "declaration", declaration)));
        reject(late);
        reject("cancelledSlots", List.of(Map.of("playerId", UUID.randomUUID(), "slot", "CARD")));
        reject("cancelledSlots", List.of(Map.of("playerId", player, "slot", "OTHER")));
        reject("gameId", UUID.randomUUID());
        reject("actionMode", "OTHER");
        var badCard = new HashMap<>(card);
        badCard.put("grade", "OTHER");
        reject("plans", List.of(Map.of("playerId", player, "card", badCard)));
        badCard.put("grade", null);
        reject("plans", List.of(Map.of("playerId", player, "card", badCard)));
        var missing = new ArrayList<>();
        missing.add(null);
        for (String field : List.of("plans", "cancelledSlots")) {
            reject(field, null);
            reject(field, missing);
        }
    }

    private void reject(String key, Object value) {
        var request = request();
        request.put(key, value);
        reject(request);
    }

    private void reject(Map<String, Object> request) {
        assertThatThrownBy(() -> deliver(request)).isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(replay);
    }

    private HashMap<String, Object> request() {
        return new HashMap<>(Map.of(
                "gameId",
                game,
                "eraNumber",
                1,
                "roundNumber",
                1,
                "actionMode",
                "TWO_SLOT",
                "plans",
                List.of(Map.of("playerId", player)),
                "cancelledSlots",
                List.of()));
    }

    private void deliver(Map<String, Object> request) {
        var envelope = new GameEventEnvelope(
                UUID.randomUUID(), game, "Game", game, Instant.EPOCH, 1, "RoundResolutionRequested");
        when(ingestion.accept(any(), any())).thenReturn(Optional.of(envelope));
        consumer.handle(MessageBuilder.<Object>withPayload(mapper.writeValueAsBytes(request))
                .build());
    }
}
