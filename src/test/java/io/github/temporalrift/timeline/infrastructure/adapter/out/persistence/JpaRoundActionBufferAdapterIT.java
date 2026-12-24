package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.transaction.TestTransaction;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.TestcontainersConfiguration;
import io.github.temporalrift.timeline.TimelineServiceApplication;
import io.github.temporalrift.timeline.domain.futureevent.CardGrade;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import({
    TestcontainersConfiguration.class,
    JpaRoundActionBufferAdapterIT.ObjectMapperTestConfig.class,
    JpaRoundHandoffAdapter.class,
    JpaRoundActionBufferAdapter.class
})
class JpaRoundActionBufferAdapterIT {

    static class ObjectMapperTestConfig {
        @Bean
        ObjectMapper objectMapper() {
            return JsonMapper.builder().findAndAddModules().build();
        }
    }

    @Autowired
    RoundHandoffPort handoffs;

    @Test
    void durableRequestAndCompletedRoundSurviveRollback(@Autowired ProcessedEventJpaRepository processed) {
        var game = UUID.randomUUID();
        var first = new Coordinate(game, 1, 1);
        var last = new Coordinate(game, 1, 3);
        handoffs.lock(first);
        handoffs.save(first, Handoff.PROCESSED);
        handoffs.save(last, handoffs.lock(last).requestResolution());
        TestTransaction.flagForCommit();
        TestTransaction.end();

        TestTransaction.start();
        assertThat(handoffs.lock(first)).isEqualTo(Handoff.PROCESSED);
        assertThat(handoffs.lock(last)).isEqualTo(Handoff.EMPTY.requestResolution());
        handoffs.save(last, Handoff.PROCESSED.requestResolution());
        processed.claim(last.replayId(), Coordinate.REPLAY_CONSUMER);
        TestTransaction.flagForRollback();
        TestTransaction.end();

        TestTransaction.start();
        assertThat(handoffs.lock(last)).isEqualTo(Handoff.EMPTY.requestResolution());
        assertThat(processed.existsByEventIdAndConsumer(last.replayId(), Coordinate.REPLAY_CONSUMER))
                .isFalse();
        assertThat(handoffs.lock(new Coordinate(UUID.randomUUID(), 1, 1))).isEqualTo(Handoff.EMPTY);
    }

    @Test
    void retirementBeforeSelectionSurvivesLateRequestsWithoutEnablingTwoSlot() {
        var game = UUID.randomUUID();
        handoffs.retireThrough(game, 2);
        handoffs.retireThrough(game, 1);
        assertThat(handoffs.lock(new Coordinate(game, 2, 1))).isEqualTo(Handoff.RETIRED);
        assertThat(handoffs.lock(new Coordinate(game, 3, 1))).isEqualTo(Handoff.EMPTY);
        assertThat(handoffs.isTwoSlot(game)).isFalse();
        handoffs.selectTwoSlot(game);
        assertThat(handoffs.isTwoSlot(game)).isTrue();
        assertThat(handoffs.lock(new Coordinate(game, 1, 1))).isEqualTo(Handoff.RETIRED);
        handoffs.retireThrough(game, Integer.MAX_VALUE);
        assertThat(handoffs.lock(new Coordinate(game, 3, 1))).isEqualTo(Handoff.RETIRED);
        assertThat(handoffs.lock(new Coordinate(UUID.randomUUID(), 1, 1))).isEqualTo(Handoff.EMPTY);
    }

    @Test
    void handoffRetainsFrozenActionsUntilRetirementAndSeparatesRounds() {
        var game = UUID.randomUUID();
        var key = new Coordinate(game, 1, 1);
        assertThat(handoffs.isTwoSlot(game)).isFalse();
        handoffs.selectTwoSlot(game);
        handoffs.selectTwoSlot(game);
        assertThat(handoffs.isTwoSlot(game)).isTrue();
        var scan = scanAction(List.of(UUID.randomUUID()));
        var input = new FrozenRound(List.of(scan), Set.of(scan.envelopeEventId()));
        handoffs.save(key, handoffs.lock(key).receive(input));
        var pending = handoffs.lock(key);
        assertThat(pending.input()).isEqualTo(input);
        assertThat(pending.ready()).isFalse();
        assertThat(pending.close().ready()).isTrue();
        handoffs.save(key, pending.close().finish());
        var settled = handoffs.lock(key);
        assertThat(settled.input()).isEqualTo(input);
        assertThat(settled.settled()).isTrue();
        assertThat(settled.receive(new FrozenRound(List.of(), Set.of()))).isEqualTo(settled);
        assertThat(settled.requestResolution().ready()).isFalse();
        var late = new Coordinate(game, 1, 2);
        assertThat(handoffs.lock(late)).isEqualTo(Handoff.EMPTY);
        handoffs.save(late, pending);
        handoffs.retireThrough(game, 1);
        assertThat(handoffs.lock(late).receive(input)).isEqualTo(Handoff.RETIRED);
        assertThat(handoffs.lock(new Coordinate(game, 2, 1))).isEqualTo(Handoff.EMPTY);
    }

    @Autowired
    JdbcClient jdbc;

    @Test
    void controlledAbortRepairsReadyInputWithoutDiscardingTheClose() throws IOException {
        var key = new Coordinate(UUID.randomUUID(), 1, 2);
        var plan = new FrozenRound(List.of(scanAction(List.of(UUID.randomUUID()))), Set.of());
        handoffs.save(key, handoffs.lock(key).close().receive(plan));
        var revision = revisionOf(key);
        assertThat(abortPlan(key, "stale")).isZero();
        assertThat(abortPlan(key, revision)).isOne();
        assertThat(handoffs.lock(key)).isEqualTo(Handoff.EMPTY.close());
        assertThat(handoffs.lock(key)
                        .receive(new FrozenRound(List.of(), Set.of()))
                        .ready())
                .isTrue();
    }

    @Test
    void controlledAbortPreservesResolutionAndCannotChangeSettledRounds() throws IOException {
        var key = new Coordinate(UUID.randomUUID(), 1, 3);
        var plan = new FrozenRound(List.of(scanAction(List.of(UUID.randomUUID()))), Set.of());
        handoffs.save(key, handoffs.lock(key).requestResolution().receive(plan));
        var revision = revisionOf(key);
        assertThat(abortPlan(key, "stale")).isZero();
        assertThat(handoffs.lock(key).input()).isEqualTo(plan);
        assertThat(abortPlan(key, revision)).isOne();
        assertThat(abortPlan(key, revision)).isZero();
        var repaired = handoffs.lock(key);
        assertThat(repaired).isEqualTo(Handoff.EMPTY.requestResolution());
        var corrected = new FrozenRound(List.of(), Set.of());
        assertThat(repaired.receive(corrected).close().ready()).isTrue();
        handoffs.save(key, Handoff.PROCESSED);
        assertThat(abortPlan(key, revision)).isZero();
        assertThat(handoffs.lock(key)).isEqualTo(Handoff.PROCESSED);
    }

    private String revisionOf(Coordinate key) {
        return jdbc.sql("""
                SELECT CAST(xmin AS text) FROM round_handoff
                WHERE game_id=? AND era_number=? AND round_number=?
                """)
                .params(key.gameId(), key.eraNumber(), key.roundNumber())
                .query(String.class)
                .single();
    }

    private int abortPlan(Coordinate key, String revision) throws IOException {
        var script =
                new ClassPathResource("operations/abort-pending-plan.sql").getContentAsString(StandardCharsets.UTF_8);
        return jdbc.sql(script)
                .param("gameId", key.gameId())
                .param("era", key.eraNumber())
                .param("round", key.roundNumber())
                .param("revision", revision)
                .update();
    }

    @Autowired
    RoundActionBufferPort buffer;

    @Autowired
    RoundActionBufferJpaRepository jpaRepository;

    @Test
    void save_listModeScan_roundTripsTargetEventIds() {
        var gameId = UUID.randomUUID();
        var eventId1 = UUID.randomUUID();
        var eventId2 = UUID.randomUUID();
        var action = scanAction(List.of(eventId1, eventId2));

        buffer.save(gameId, 1, 1, action);

        var found = buffer.findByRound(gameId, 1, 1);
        assertThat(found).hasSize(1);
        assertThat(found.getFirst().targetEventIds()).containsExactly(eventId1, eventId2);
        assertThat(found.getFirst().targetEventId()).isNull();
    }

    @Test
    void save_scalarModeAction_leavesTargetEventIdsEmpty() {
        var gameId = UUID.randomUUID();
        var targetEventId = UUID.randomUUID();
        var action = new BufferedAction(
                ActionKind.CARD_PLAYED,
                "PUSH",
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                targetEventId,
                null,
                null,
                UUID.randomUUID(),
                null,
                null,
                CardGrade.II,
                UUID.randomUUID());

        buffer.save(gameId, 1, 1, action);

        var found = buffer.findByRound(gameId, 1, 1);
        assertThat(found).hasSize(1);
        assertThat(found.getFirst().targetEventIds()).isEmpty();
        assertThat(found.getFirst().targetEventId()).isEqualTo(targetEventId);
    }

    @Test
    void findByRound_persistedTargetEventIdsContainsNull_dropsTheNullEntryInstead() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var action = new BufferedAction(
                ActionKind.CARD_PLAYED,
                "SCAN",
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                List.of(),
                null,
                null,
                null,
                null,
                CardGrade.I,
                UUID.randomUUID());
        var entity =
                new RoundActionBufferEntity(new RoundKey(gameId, 1, 1), action, "[\"" + eventId + "\", null]", null);
        jpaRepository.save(entity);

        var found = buffer.findByRound(gameId, 1, 1);

        assertThat(found).hasSize(1);
        assertThat(found.getFirst().targetEventIds()).containsExactly(eventId);
    }

    @Test
    void save_gradeTwoNullify_roundTripsBothPlayerTargets() {
        var gameId = UUID.randomUUID();
        var targets = List.of(UUID.randomUUID(), UUID.randomUUID());
        var action = nullifyAction(targets);

        buffer.save(gameId, 1, 1, action);
        jpaRepository.flush();

        var found = buffer.findByRound(gameId, 1, 1);
        assertThat(found).containsExactly(action);
        assertThat(found.getFirst().targetPlayerIds()).containsExactlyElementsOf(targets);
    }

    private static BufferedAction nullifyAction(List<UUID> targets) {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                "NULLIFY",
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                null,
                null,
                null,
                null,
                targets,
                CardGrade.II,
                UUID.randomUUID());
    }

    private static BufferedAction scanAction(List<UUID> targetEventIds) {
        return new BufferedAction(
                ActionKind.CARD_PLAYED,
                "SCAN",
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                targetEventIds,
                null,
                null,
                null,
                null,
                CardGrade.II,
                UUID.randomUUID());
    }
}
