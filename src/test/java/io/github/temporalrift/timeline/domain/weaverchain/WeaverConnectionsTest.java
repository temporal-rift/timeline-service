package io.github.temporalrift.timeline.domain.weaverchain;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Link;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Theme;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Lineage;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Print;

class WeaverConnectionsTest {
    private final UUID game = UUID.randomUUID();
    private final UUID player = UUID.randomUUID();
    private final UUID pact = UUID.randomUUID();
    private final UUID ship = UUID.randomUUID();
    private final UUID vote = UUID.randomUUID();
    private final UUID restart = UUID.randomUUID();
    private final UUID x = UUID.randomUUID();
    private final UUID y = UUID.randomUUID();
    private final Target carried = new Target(ship, x);
    private final Target fresh = new Target(vote, y);
    private final Target other = new Target(restart, y);
    private final Link anchor = new Link(pact, UUID.randomUUID(), 1);
    private final Lineage prior =
            new Lineage(player, List.of(anchor), List.of(anchor), List.of(Theme.POLITICS, Theme.SURVIVAL));
    private final Map<UUID, Print> cards = Map.of(
            ship, new Print(Theme.SURVIVAL, List.of(Theme.INFRASTRUCTURE, Theme.POLITICS)),
            vote, new Print(Theme.POLITICS, List.of(Theme.KNOWLEDGE, Theme.ANOMALY)),
            restart, new Print(Theme.CONFLICT, List.of(Theme.ANOMALY, Theme.KNOWLEDGE)),
            pact, new Print(Theme.INFRASTRUCTURE, prior.successors()));

    private FutureEvent board(Target target, int weight) {
        return FutureEvent.replay(
                target.eventId(),
                List.of(new FutureEventDrafted(
                        target.eventId(),
                        List.of(
                                new Outcome(target.outcomeId(), "target", weight),
                                new Outcome(UUID.randomUUID(), "alternative", 100 - weight)))));
    }

    private WeaverConnections open(Lineage lineage, Target... revealed) {
        var events = java.util.Arrays.stream(revealed)
                .map(t -> EraOpeningPublished.Event.snapshot(board(t, 50)))
                .toList();
        return WeaverConnections.open(lineage, new EraOpeningPublished(game, 2, events), cards);
    }

    @Test
    void spentTapestryRemainsUnavailableUntilNextOpening() {
        var links = List.of(anchor, new Link(vote, y, 2));
        var lineage = new Lineage(player, links, links, prior.successors());
        var armed = open(lineage, carried, other)
                .thread(player, carried, false, true)
                .arm(player);
        assertThat(armed.protects(ship, x)).isTrue();
        assertThat(armed.arm(player)).isSameAs(armed);
        var spent = armed.disarm();
        assertThat(spent.arm(player)).isSameAs(spent);
        assertThat(spent.protects(ship, x)).isFalse();
        assertThat(spent.move(player, other).arm(player).guarded()).isFalse();
        assertThat(spent.invalidate(carried)
                        .thread(player, other, false, true)
                        .arm(player)
                        .guarded())
                .isFalse();
        var closed = spent.settle(3, null, false).state();
        assertThat(closed.tapestrySpent()).isTrue();
        var next = open(closed.lineage(), carried).thread(player, carried, false, true);
        assertThat(next.arm(player).protects(ship, x)).isTrue();
    }

    @Test
    void hiddenUntilFirstLiveCommitmentAndClearAfterFailure() {
        var state = open(Lineage.EMPTY, carried);
        assertThat(state.snapshot(game, 2)).isEmpty();
        var blocked = state.thread(player, carried, true, false);
        assertThat(blocked.snapshot(game, 2)).isEmpty();
        assertThat(blocked.settle(2, null, false).evaluations().getFirst().reason())
                .isEqualTo(Reason.CANCELLED);
        var live = blocked.thread(player, carried, false, true);
        assertThat(live.snapshot(game, 2).orElseThrow().pendingLink()).isEqualTo(carried);
        var lost = live.invalidate(carried);
        assertThat(lost.snapshot(game, 2).orElseThrow().pendingLink()).isNull();
        assertThat(lost.settle(2, null, false).evaluations().getFirst().reason())
                .isEqualTo(Reason.TARGET_REMOVED);
        assertThat(open(lost.lineage(), fresh).snapshot(game, 3)).isEmpty();
        assertThat(live.settle(2, board(carried, 50), true)
                        .evaluations()
                        .getFirst()
                        .qualified())
                .isTrue();
    }

    @Test
    void movingBeforeInvalidationUsesFinalCoordinateAndFrozenAvailability() {
        var opening = open(prior, carried, fresh, other);
        assertThat(opening.matches()).containsExactly(ship, vote);
        var threaded = opening.thread(player, carried, false, true);
        assertThat(threaded.thread(player, other, false, true)).isSameAs(threaded);
        assertThat(threaded.arm(player).guarded()).isFalse();
        var moved = threaded.move(player, fresh).invalidate(carried);
        assertThat(moved.pending()).isEqualTo(fresh);
        var result = moved.settle(2, board(fresh, 50), true);
        assertThat(result.evaluations().getFirst().qualified()).isTrue();
        var snapshot = result.state().snapshot(game, 2).orElseThrow();
        assertThat(snapshot.openingMatchingEventIds()).containsExactly(ship, vote);
        assertThat(snapshot.successorThemes()).isEqualTo(cards.get(vote).successors());
        assertThat(snapshot.activeLinks()).containsExactly(anchor, new Link(vote, y, 2));
        var next = open(result.state().lineage(), fresh, other);
        assertThat(next.thread(player, fresh, false, true)).isSameAs(next);
        var armed = next.thread(player, other, false, true).arm(player);
        assertThat(armed.move(player, fresh)).isSameAs(armed);
        assertThat(armed.protects(restart, y)).isTrue();
        assertThat(armed.protects(restart, x)).isFalse();
        assertThat(armed.disarm().protects(restart, y)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void restartPreservesHistoryAndOnlyScoresWithoutOpeningMatch(boolean available) {
        var previous = new Link(UUID.randomUUID(), UUID.randomUUID(), 1);
        var links = List.of(previous, anchor);
        var lineage = new Lineage(player, links, links, prior.successors());
        var opening = available ? open(lineage, carried, other) : open(lineage, other);
        var pending = opening.thread(player, other, false, true).arm(player);
        var result = pending.settle(3, board(other, 60), true);
        assertThat(result.evaluations().getFirst().reason())
                .isEqualTo(available ? Reason.RESTART_INELIGIBLE : Reason.QUALIFIED);
        var confirmed = new Link(restart, y, 3);
        assertThat(result.state().lineage().active()).containsExactly(confirmed);
        assertThat(result.state().lineage().history()).containsExactly(previous, anchor, confirmed);
        assertThat(result.state().guarded()).isFalse();
        assertThat(open(result.state().lineage(), fresh)
                        .thread(player, fresh, false, true)
                        .arm(player)
                        .guarded())
                .isFalse();
        var stalled = pending.settle(3, null, false);
        assertThat(stalled.state().lineage()).isEqualTo(lineage);
        assertThat(stalled.evaluations().getFirst().reason()).isEqualTo(Reason.NOT_CLEAN);
        var trailing = pending.settle(3, board(other, 40), true);
        assertThat(trailing.state().lineage()).isEqualTo(lineage);
        assertThat(trailing.evaluations().getFirst().reason()).isEqualTo(Reason.NOT_LEADING);
    }

    @Test
    void confirmedInstanceAndDeadBranchesAreExcluded() {
        var old = new Link(ship, x, 1);
        var links = List.of(old, anchor);
        var lineage = new Lineage(player, links, links, prior.successors());
        var opening = new EraOpeningPublished(
                game,
                3,
                List.of(
                        EraOpeningPublished.Event.snapshot(board(carried, 50)),
                        new EraOpeningPublished.Event(vote, List.of(new EraOpeningPublished.Branch(y, 0, false)))));
        assertThat(WeaverConnections.open(lineage, opening, cards).matches()).isEmpty();
    }
}
