package io.github.temporalrift.timeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.MockMvc;

import io.github.temporalrift.timeline.application.port.in.GetChainUseCase;
import io.github.temporalrift.timeline.domain.membership.GameMembership;
import io.github.temporalrift.timeline.domain.membership.MemberFaction;
import io.github.temporalrift.timeline.domain.port.out.EraPlayersPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.GameMembershipPort;
import io.github.temporalrift.timeline.infrastructure.config.PlayerAuthenticationToken;
import io.github.temporalrift.timeline.shared.PlayerPrincipal;

/** Kafka replay must preserve the pre-draw lineage even when a different outcome wins. */
@TimelineServiceIntegrationTest
class WeaverChainConflictIT {

    private final UUID game = UUID.randomUUID();
    private final UUID weaver = UUID.randomUUID();
    private final UUID eraser = UUID.randomUUID();

    @Autowired
    FutureEventEraIndexPort index;

    @Autowired
    GetChainUseCase query;

    @Autowired
    GameMembershipPort memberships;

    @Autowired
    EraPlayersPort rosters;

    @Autowired
    MockMvc mvc;

    @Autowired
    GameEventsTestPublisher publisher;

    @Autowired
    TimelineEventsTestCollector collector;

    @Autowired
    DrawRoll drawRoll;

    @BeforeEach
    void clearCollector() {
        drawRoll.pin(0);
        collector.received.clear();
    }

    @AfterEach
    void releaseDrawRoll() {
        drawRoll.release();
    }

    @Test
    void matchingThreadsConfirmBeforeDrawAndTapestryBlocksTheFirstFeasibleErasure() throws Exception {
        publisher.gameStarted(game, List.of(weaver, eraser));
        memberships.save(new GameMembership(game, weaver, MemberFaction.WEAVERS));
        for (int era = 1; era <= 3; era++) {
            var leader = UUID.randomUUID();
            var event = era == 3 ? openAcrossRosterBoundary(leader) : open(era, leader);
            publisher.special(game, era, 1, weaver, "THREAD", event, leader);
            var frozen = publisher.freeze(game, era, 1);
            publisher.publish(game, "RoundResolutionRequested", frozen);
            publisher.closeOnly(game, era, 1, UUID.randomUUID());
            publisher.publish(game, "RoundResolutionRequested", frozen);
            if (era == 3) {
                publisher.special(game, era, 2, weaver, "TAPESTRY", null, null);
                publisher.special(game, era, 2, eraser, "ANNIHILATE", event, leader);
            }
            finish(era);
            var state = index.connections(game, era).orElseThrow();
            assertThat(state.pending()).isNull();
            assertThat(state.lineage().history()).hasSize(era);
            assertThat(state.lineage().active()).hasSize(era);
            assertThat(state.lineage().active().getLast().outcomeId()).isEqualTo(leader);
            var visible = query.get(game, weaver);
            assertThat(visible.links()).isEqualTo(state.lineage().active());
            assertThat(visible.pendingLink()).isNull();
            assertThat(visible.protectionArmed()).isFalse();
            if (era > 1) {
                assertThat(state.matches()).containsExactly(event);
            }
            var applied = collector.messagesFor(game).stream()
                    .filter(message -> "OutcomeApplied".equals(message.eventType()))
                    .filter(message -> event.toString().equals(message.payload().get("eventId")))
                    .findFirst()
                    .orElseThrow();
            assertThat(applied.payload())
                    .containsKey("winningOutcomeId")
                    .doesNotContainEntry("winningOutcomeId", leader.toString());
        }
        assertThat(collector.eventTypesFor(game)).doesNotContain("ChainCompleted", "ChainLinkAdded", "ParadoxDetected");
    }

    @Test
    void reweaveMovesBeforeTheOldTargetIsInvalidated() {
        publisher.gameStarted(game, List.of(weaver, eraser));
        var leader = UUID.randomUUID();
        var event = open(1, leader);
        publisher.special(game, 1, 1, weaver, "THREAD", event, first);
        publisher.actionRoundClosed(game, 1, 1);
        publisher.special(game, 1, 2, weaver, "REWEAVE", event, leader);
        publisher.special(game, 1, 2, eraser, "ANNIHILATE", event, first);
        finish(1);
        var lineage = index.connections(game, 1).orElseThrow().lineage();
        assertThat(lineage.history())
                .singleElement()
                .satisfies(link -> assertThat(link.outcomeId()).isEqualTo(leader));
    }

    @Test
    void removingTheTargetWithoutProtectionLeavesNoAnchor() {
        publisher.gameStarted(game, List.of(weaver, eraser));
        var leader = UUID.randomUUID();
        var event = open(1, leader);
        publisher.special(game, 1, 1, weaver, "THREAD", event, leader);
        publisher.actionRoundClosed(game, 1, 1);
        publisher.special(game, 1, 2, eraser, "ANNIHILATE", event, leader);
        finish(1);
        var state = index.connections(game, 1).orElseThrow();
        assertThat(state.pending()).isNull();
        assertThat(state.lineage().history()).isEmpty();
    }

    private UUID openAcrossRosterBoundary(UUID leader) throws Exception {
        var previous = query.get(game, weaver);
        publisher.eraStarted(game, 3, List.of(weaver, eraser));
        await().atMost(Duration.ofSeconds(30)).until(() -> rosters.find(game, 3).isPresent());
        assertVisible(previous);
        var event = draw(3, leader);
        await().atMost(Duration.ofSeconds(30))
                .until(() -> index.latestConnectionEra(game).orElse(0) == 3);
        assertVisible(previous);
        return event;
    }

    private void assertVisible(GetChainUseCase.Result previous) throws Exception {
        mvc.perform(get("/api/v1/games/{gameId}/chains", game)
                        .with(authentication(new PlayerAuthenticationToken(new PlayerPrincipal(weaver)))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.chainId").value(previous.chainId().toString()))
                .andExpect(jsonPath("$.chainLength").value(2))
                .andExpect(jsonPath("$.links[1].eventId")
                        .value(previous.links().getLast().eventId().toString()));
    }

    @Test
    void drawnEraIsReadableBeforeItsRosterArrives() {
        publisher.gameStarted(game, List.of(weaver, eraser));
        memberships.save(new GameMembership(game, weaver, MemberFaction.WEAVERS));
        var leader = UUID.randomUUID();
        var event = open(1, leader);
        publisher.special(game, 1, 1, weaver, "THREAD", event, leader);
        publisher.actionRoundClosed(game, 1, 1);
        finish(1);
        var previous = query.get(game, weaver);
        draw(2, UUID.randomUUID());
        await().atMost(Duration.ofSeconds(30))
                .until(() -> index.latestConnectionEra(game).orElse(0) == 2);
        assertThat(rosters.find(game, 2)).isEmpty();
        assertThat(query.get(game, weaver)).isEqualTo(previous);
    }

    @Test
    void gameEndClearsAndPublishesPendingTargetDespiteNewerRoster() {
        publisher.gameStarted(game, List.of(weaver, eraser));
        var leader = UUID.randomUUID();
        var event = open(1, leader);
        publisher.special(game, 1, 1, weaver, "THREAD", event, leader);
        publisher.actionRoundClosed(game, 1, 1);
        await().atMost(Duration.ofSeconds(30))
                .until(() -> index.readConnections(game, 1)
                        .filter(state -> state.pending() != null)
                        .isPresent());
        publisher.eraStarted(game, 2, List.of(weaver, eraser));
        await().atMost(Duration.ofSeconds(30)).until(() -> rosters.find(game, 2).isPresent());
        publisher.gameEnded(game, "NORMAL");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(index.readConnections(game, 1).orElseThrow().pending()).isNull();
            var snapshots = collector.messagesFor(game).stream()
                    .filter(message -> "WeaverConnectionStatePublished".equals(message.eventType()))
                    .map(TimelineEventsTestCollector.CollectedMessage::payload)
                    .toList();
            assertThat(snapshots).hasSize(2);
            assertThat(snapshots.getFirst()).containsKey("pendingLink");
            assertThat(snapshots.getLast()).doesNotContainKey("pendingLink");
        });
    }

    private UUID first;

    private UUID open(int era, UUID leader) {
        publisher.eraStarted(game, era, List.of(weaver, eraser));
        return draw(era, leader);
    }

    private UUID draw(int era, UUID leader) {
        var event = UUID.randomUUID();
        first = UUID.randomUUID();
        var theme = era % 2 == 1 ? "POLITICS" : "SURVIVAL";
        var successor = era % 2 == 1 ? "SURVIVAL" : "POLITICS";
        publisher.publish(
                game,
                "EventsDrawn",
                Map.of(
                        "gameId",
                        game,
                        "eraNumber",
                        era,
                        "events",
                        List.of(Map.of(
                                "eventId",
                                event,
                                "title",
                                "Anchor",
                                "theme",
                                theme,
                                "successorThemes",
                                List.of(successor, "CONFLICT"),
                                "carryOverState",
                                "FRESH",
                                "outcomes",
                                List.of(outcome(first, 20), outcome(leader, 55), outcome(UUID.randomUUID(), 25))))));
        return event;
    }

    private static Map<String, Object> outcome(UUID id, int weight) {
        return Map.of("outcomeId", id, "description", "Outcome", "initialProbability", weight);
    }

    private void finish(int era) {
        publisher.actionRoundClosed(game, era, 2);
        publisher.actionRoundClosed(game, era, 3);
        publisher.resolutionStarted(game, era, UUID.randomUUID());
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(collector.eventTypesFor(game))
                        .filteredOn("EraResolutionCompleted"::equals)
                        .hasSize(era));
    }
}
