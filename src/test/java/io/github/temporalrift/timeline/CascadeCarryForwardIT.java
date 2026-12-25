package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * End-to-end proof that an outcome erased and CASCADE-armed in one era is re-erased exactly once in the next era
 * when its event carries there, and that the CASCADE is rejected in its own era when the event resolves normally.
 */
@TimelineServiceIntegrationTest
class CascadeCarryForwardIT {

    private static final String CASCADE_CARRIED_FORWARD = "CascadeCarriedForward";
    private static final String ERA_RESOLUTION_COMPLETED = "EraResolutionCompleted";
    private static final String SPECIAL_REJECTED = "SpecialRejected";

    @Autowired
    GameEventsTestPublisher publisher;

    @Autowired
    TimelineEventsTestCollector collector;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @BeforeEach
    void clearCollector() {
        collector.received.clear();
    }

    @Test
    void cascadeArmedAgainstAnErasureThatCarriesForward_reappliesTheErasureExactlyOnceNextEra() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var erasedOutcomeId = UUID.randomUUID();

        driveEra1ToStallWithAnArmedCascade(gameId, eventId, erasedOutcomeId);

        assertThat(jdbcTemplate.queryForObject(
                        "SELECT era_number FROM cascade_carry_forward WHERE event_id = ? AND outcome_id = ?",
                        Integer.class,
                        eventId,
                        erasedOutcomeId))
                .isEqualTo(2);

        publisher.threeOutcomeEventDrawn(
                gameId, 2, eventId, "STALLED", erasedOutcomeId, 40, UUID.randomUUID(), 35, UUID.randomUUID(), 25);

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(gameId)).contains(CASCADE_CARRIED_FORWARD));
        var applied = collector.messagesFor(gameId).stream()
                .filter(m -> CASCADE_CARRIED_FORWARD.equals(m.eventType()))
                .findFirst()
                .orElseThrow()
                .payload();
        assertThat(applied).containsEntry("eraNumber", 2);
        assertThat(applied.get("targetEventId")).hasToString(eventId.toString());
        assertThat(applied.get("targetOutcomeId")).hasToString(erasedOutcomeId.toString());
        assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM cascade_carry_forward WHERE event_id = ?", Integer.class, eventId))
                .isZero();
    }

    @Test
    void redeliveredEraStart_appliesTheCarryForwardOnlyOnce() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var erasedOutcomeId = UUID.randomUUID();
        var eraTwoDrawEnvelopeId = UUID.randomUUID();

        driveEra1ToStallWithAnArmedCascade(gameId, eventId, erasedOutcomeId);

        publisher.publish(
                gameId, "EventsDrawn", eraTwoRedrawPayload(gameId, eventId, erasedOutcomeId), eraTwoDrawEnvelopeId);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(gameId)).contains(CASCADE_CARRIED_FORWARD));

        // Redelivered with the same envelope eventId — GameEventIngestion's idempotency claim must reject it
        // before applyPendingCascades ever runs a second time.
        publisher.publish(
                gameId, "EventsDrawn", eraTwoRedrawPayload(gameId, eventId, erasedOutcomeId), eraTwoDrawEnvelopeId);

        await().pollDelay(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(collector.messagesFor(gameId).stream()
                                .filter(m -> CASCADE_CARRIED_FORWARD.equals(m.eventType()))
                                .count())
                        .isEqualTo(1));
    }

    @Test
    void cascadeOnAnEventThatResolvesNormally_isRejectedInTheSameEraWithNothingPending() {
        var gameId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var erasedOutcomeId = UUID.randomUUID();

        publisher.gameStarted(gameId);
        publisher.threeOutcomeEventDrawn(
                gameId, 1, eventId, UUID.randomUUID(), 40, UUID.randomUUID(), 35, erasedOutcomeId, 25);
        awaitEraIndexed(gameId);
        publisher.specialActionPlayed(gameId, 1, 2, eventId, "ANNIHILATE", erasedOutcomeId);
        publisher.specialActionPlayed(gameId, 1, 2, eventId, "CASCADE", erasedOutcomeId);
        publisher.actionRoundClosed(gameId, 1, 1);
        publisher.actionRoundClosed(gameId, 1, 2);
        publisher.actionRoundClosed(gameId, 1, 3);
        publisher.resolutionStarted(gameId, 1, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(gameId)).contains(SPECIAL_REJECTED));
        var rejected = collector.messagesFor(gameId).stream()
                .filter(m -> SPECIAL_REJECTED.equals(m.eventType()))
                .findFirst()
                .orElseThrow()
                .payload();
        assertThat(rejected).containsEntry("eraNumber", 1).containsEntry("reason", "EVENT_NOT_CARRIED");
        assertThat(rejected.get("targetOutcomeId")).hasToString(erasedOutcomeId.toString());
        assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM cascade_carry_forward WHERE event_id = ?", Integer.class, eventId))
                .isZero();
    }

    /** Drafts one event, arms a CASCADE against an outcome ANNIHILATEd in the same round, and STALLs the event
     * so it carries into era 2 — the only way anything is left for the carry-forward to apply to. */
    private void driveEra1ToStallWithAnArmedCascade(UUID gameId, UUID eventId, UUID erasedOutcomeId) {
        publisher.gameStarted(gameId);
        publisher.threeOutcomeEventDrawn(
                gameId, 1, eventId, erasedOutcomeId, 40, UUID.randomUUID(), 35, UUID.randomUUID(), 25);
        awaitEraIndexed(gameId);

        publisher.specialActionPlayed(gameId, 1, 2, eventId, "ANNIHILATE", erasedOutcomeId);
        publisher.specialActionPlayed(gameId, 1, 2, eventId, "CASCADE", erasedOutcomeId);
        publisher.cardPlayedInRound(gameId, 1, 2, eventId, "STALL", "II", null, null);
        publisher.actionRoundClosed(gameId, 1, 1);
        publisher.actionRoundClosed(gameId, 1, 2);
        publisher.actionRoundClosed(gameId, 1, 3);
        publisher.resolutionStarted(gameId, 1, UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(gameId)).contains(ERA_RESOLUTION_COMPLETED));
    }

    private void awaitEraIndexed(UUID gameId) {
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                                "SELECT COUNT(*) FROM future_event_era_index WHERE game_id = ? AND era_number = ?",
                                Integer.class,
                                gameId,
                                1))
                        .isEqualTo(1));
    }

    private static Map<String, Object> eraTwoRedrawPayload(UUID gameId, UUID eventId, UUID erasedOutcomeId) {
        return Map.of(
                "gameId",
                gameId,
                "eraNumber",
                2,
                "events",
                List.of(Map.of(
                        "eventId",
                        eventId,
                        "theme",
                        "POLITICS",
                        "successorThemes",
                        List.of("SURVIVAL", "CONFLICT"),
                        "title",
                        "Test Future Event",
                        "carryOverState",
                        "STALLED",
                        "outcomes",
                        List.of(
                                outcome(erasedOutcomeId, "a", 40),
                                outcome(UUID.randomUUID(), "b", 35),
                                outcome(UUID.randomUUID(), "c", 25)))));
    }

    private static Map<String, Object> outcome(UUID outcomeId, String description, int initialProbability) {
        return Map.of("outcomeId", outcomeId, "description", description, "initialProbability", initialProbability);
    }
}
