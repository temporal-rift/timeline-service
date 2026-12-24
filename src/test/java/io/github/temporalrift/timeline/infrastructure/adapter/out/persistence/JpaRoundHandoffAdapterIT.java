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
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.SlotTarget;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ContextConfiguration(classes = TimelineServiceApplication.class)
@Import({
    TestcontainersConfiguration.class,
    JpaRoundHandoffAdapterIT.ObjectMapperTestConfig.class,
    JpaRoundHandoffAdapter.class
})
class JpaRoundHandoffAdapterIT {
    private static final Handoff SETTLED =
            Handoff.EMPTY.close().receive(new FrozenRound(List.of(), Set.of())).finish();

    static class ObjectMapperTestConfig {
        @Bean
        ObjectMapper objectMapper() {
            return JsonMapper.builder().findAndAddModules().build();
        }
    }

    @Autowired
    RoundHandoffPort handoffs;

    @Test
    void durableRequestAndCompletedRoundSurviveRollback() {
        var game = UUID.randomUUID();
        var first = new Coordinate(game, 1, 1);
        var last = new Coordinate(game, 1, 3);
        handoffs.lock(first);
        handoffs.save(first, SETTLED);
        handoffs.save(last, handoffs.lock(last).requestResolution());
        TestTransaction.flagForCommit();
        TestTransaction.end();

        TestTransaction.start();
        assertThat(handoffs.lock(first)).isEqualTo(SETTLED);
        assertThat(handoffs.lock(last)).isEqualTo(Handoff.EMPTY.requestResolution());
        handoffs.save(last, SETTLED.requestResolution());
        TestTransaction.flagForRollback();
        TestTransaction.end();

        TestTransaction.start();
        assertThat(handoffs.lock(last)).isEqualTo(Handoff.EMPTY.requestResolution());
        assertThat(handoffs.lock(new Coordinate(UUID.randomUUID(), 1, 1))).isEqualTo(Handoff.EMPTY);
    }

    @Test
    void retirementSurvivesLateRequests() {
        var game = UUID.randomUUID();
        handoffs.retireThrough(game, 2);
        handoffs.retireThrough(game, 1);
        assertThat(handoffs.lock(new Coordinate(game, 2, 1))).isEqualTo(Handoff.RETIRED);
        assertThat(handoffs.lock(new Coordinate(game, 3, 1))).isEqualTo(Handoff.EMPTY);
        assertThat(handoffs.lock(new Coordinate(game, 1, 1))).isEqualTo(Handoff.RETIRED);
        handoffs.retireThrough(game, Integer.MAX_VALUE);
        assertThat(handoffs.lock(new Coordinate(game, 3, 1))).isEqualTo(Handoff.RETIRED);
        assertThat(handoffs.lock(new Coordinate(UUID.randomUUID(), 1, 1))).isEqualTo(Handoff.EMPTY);
    }

    @Test
    void handoffRetainsFrozenActionsUntilRetirementAndSeparatesRounds() {
        var game = UUID.randomUUID();
        var key = new Coordinate(game, 1, 1);
        var scan = scanAction(List.of(UUID.randomUUID()));
        var nullify = new BufferedAction(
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
                List.of(
                        new SlotTarget(scan.playerId(), ActionKind.CARD_PLAYED),
                        new SlotTarget(UUID.randomUUID(), ActionKind.SPECIAL_ACTION_PLAYED)),
                CardGrade.II,
                UUID.randomUUID());
        var input = new FrozenRound(List.of(scan, nullify), Set.of(scan.envelopeEventId()));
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
        handoffs.save(key, SETTLED);
        assertThat(abortPlan(key, revision)).isZero();
        assertThat(handoffs.lock(key)).isEqualTo(SETTLED);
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
