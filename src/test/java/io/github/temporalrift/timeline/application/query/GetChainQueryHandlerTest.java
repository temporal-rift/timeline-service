package io.github.temporalrift.timeline.application.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Link;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.membership.GameMembership;
import io.github.temporalrift.timeline.domain.membership.MemberFaction;
import io.github.temporalrift.timeline.domain.membership.NotGameParticipantException;
import io.github.temporalrift.timeline.domain.membership.NotWeaverException;
import io.github.temporalrift.timeline.domain.port.out.EraPlayersPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.GameMembershipPort;
import io.github.temporalrift.timeline.domain.weaverchain.ChainNotFoundException;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Lineage;

@ExtendWith(MockitoExtension.class)
class GetChainQueryHandlerTest {

    @Mock
    GameMembershipPort memberships;

    @Mock
    EraPlayersPort eraPlayers;

    @InjectMocks
    GetChainQueryHandler handler;

    @Mock
    FutureEventEraIndexPort index;

    @Test
    void readsOnlyCurrentLinksAndPendingTargetFromTheOpening() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        givenMembership(game, player, MemberFaction.WEAVERS);
        var previous = new Link(UUID.randomUUID(), UUID.randomUUID(), 1);
        var current = new Link(UUID.randomUUID(), UUID.randomUUID(), 2);
        var lineage = new Lineage(player, List.of(previous, current), List.of(current), List.of());
        var target = new Target(UUID.randomUUID(), UUID.randomUUID());
        var state = WeaverConnections.atOpening(lineage, java.util.Map.of(), List.of())
                .thread(player, target, WeaverConnections.ThreadStatus.LIVE);
        given(eraPlayers.findLatestEraNumber(game)).willReturn(Optional.of(3));
        given(index.readConnections(game, 3)).willReturn(Optional.of(state));

        var result = handler.get(game, player);

        assertThat(result.chainLength()).isOne();
        assertThat(result.links()).extracting(link -> link.eventId()).containsExactly(current.eventId());
        assertThat(result.pendingLink().eventId()).isEqualTo(target.eventId());
        assertThat(result.protectionArmed()).isFalse();
        assertThat(handler.get(game, player).chainId()).isEqualTo(result.chainId());
    }

    @Test
    void identitySurvivesGrowthAndChangesWhenTheChainRestarts() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        givenMembership(game, player, MemberFaction.WEAVERS);
        given(eraPlayers.findLatestEraNumber(game)).willReturn(Optional.of(3));
        var first = new Link(UUID.randomUUID(), UUID.randomUUID(), 1);
        var second = new Link(UUID.randomUUID(), UUID.randomUUID(), 2);
        var restart = new Link(UUID.randomUUID(), UUID.randomUUID(), 3);
        var target = new Target(UUID.randomUUID(), UUID.randomUUID());
        var initial = connections(player, List.of(first), List.of(first));
        var grown = connections(player, List.of(first, second), List.of(first, second))
                .thread(player, target, WeaverConnections.ThreadStatus.LIVE)
                .arm(player);
        var restarted = connections(player, List.of(first, second, restart), List.of(restart));
        given(index.readConnections(game, 3))
                .willReturn(Optional.of(initial))
                .willReturn(Optional.of(grown))
                .willReturn(Optional.of(restarted));
        var id = handler.get(game, player).chainId();
        var armed = handler.get(game, player);
        assertThat(armed.chainId()).isEqualTo(id);
        assertThat(armed.protectionArmed()).isTrue();
        assertThat(armed.pendingLink()).isEqualTo(target);
        var result = handler.get(game, player);
        assertThat(result.chainId()).isNotEqualTo(id);
        assertThat(result.links()).containsExactly(restart);
        assertThat(result.protectionArmed()).isFalse();
    }

    private static WeaverConnections connections(UUID player, List<Link> history, List<Link> active) {
        return WeaverConnections.atOpening(
                new Lineage(player, history, active, List.of()), java.util.Map.of(), List.of());
    }

    @Test
    void get_nonWeaverParticipant_refused() {
        var gameId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        givenMembership(gameId, playerId, MemberFaction.ERASERS);

        assertThatThrownBy(() -> handler.get(gameId, playerId)).isInstanceOf(NotWeaverException.class);

        verifyNoInteractions(eraPlayers, index);
    }

    @Test
    void get_nonParticipant_notFound() {
        var gameId = UUID.randomUUID();
        var playerId = UUID.randomUUID();
        given(memberships.find(gameId, playerId)).willReturn(Optional.empty());

        assertThatThrownBy(() -> handler.get(gameId, playerId)).isInstanceOf(NotGameParticipantException.class);

        verifyNoInteractions(eraPlayers, index);
    }

    @Test
    void noEraMeansNoChain() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        givenMembership(game, player, MemberFaction.WEAVERS);
        assertThatThrownBy(() -> handler.get(game, player)).isInstanceOf(ChainNotFoundException.class);
        verifyNoInteractions(index);
    }

    @Test
    void pendingFirstLinkIsVisibleOnlyToItsOwner() {
        var game = UUID.randomUUID();
        var player = UUID.randomUUID();
        var other = UUID.randomUUID();
        givenMembership(game, player, MemberFaction.WEAVERS);
        givenMembership(game, other, MemberFaction.WEAVERS);
        var target = new Target(UUID.randomUUID(), UUID.randomUUID());
        var state = connections(player, List.of(), List.of());
        given(eraPlayers.findLatestEraNumber(game)).willReturn(Optional.of(1));
        given(index.readConnections(game, 1))
                .willReturn(Optional.of(state.thread(player, target, WeaverConnections.ThreadStatus.LIVE)))
                .willReturn(Optional.of(state.thread(player, target, WeaverConnections.ThreadStatus.LIVE)))
                .willReturn(Optional.of(state));
        assertThatThrownBy(() -> handler.get(game, other)).isInstanceOf(ChainNotFoundException.class);
        assertThat(handler.get(game, player).pendingLink()).isEqualTo(target);
        assertThatThrownBy(() -> handler.get(game, player)).isInstanceOf(ChainNotFoundException.class);
    }

    private void givenMembership(UUID gameId, UUID playerId, MemberFaction faction) {
        given(memberships.find(gameId, playerId))
                .willReturn(Optional.of(new GameMembership(gameId, playerId, faction)));
    }
}
