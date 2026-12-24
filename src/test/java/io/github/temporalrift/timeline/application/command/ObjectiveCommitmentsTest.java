package io.github.temporalrift.timeline.application.command;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ActionKind;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ForesightMode;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;

class ObjectiveCommitmentsTest {
    private final UUID game = UUID.randomUUID();
    private final UUID event = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final RoundHandoffPort rounds = mock(RoundHandoffPort.class);

    private BufferedAction action(String name) {
        return new BufferedAction(
                ActionKind.SPECIAL_ACTION_PLAYED,
                null,
                name,
                UUID.randomUUID(),
                null,
                event,
                null,
                null,
                target,
                null,
                null,
                null,
                UUID.randomUUID(),
                "FORESIGHT".equals(name) ? ForesightMode.WRITE : null,
                null);
    }

    private void save(int number, List<BufferedAction> actions, Set<UUID> cancelled) {
        given(rounds.lock(new Coordinate(game, 1, number)))
                .willReturn(new Handoff(true, new FrozenRound(actions, cancelled), true, false));
    }

    private EraResolutionCompleted terminal(TerminalState state) {
        return new EraResolutionCompleted(
                game,
                1,
                List.of(new TerminalResolution(
                        event, 0, state, state == TerminalState.OUTCOME_APPLIED ? target : null)));
    }

    private ObjectiveEvaluation qualified(UUID player) {
        return new ObjectiveEvaluation(player, event, target, true, Reason.QUALIFIED);
    }

    @Test
    void allFiveActorsMustBePresentExactlyOnceAndClean() {
        var campaign = action("RALLY");
        var thread = action("THREAD");
        var rewrite = action("REWRITE");
        var removal = action("ANNIHILATE");
        var writer = UUID.randomUUID();
        save(3, List.of(action("MIMIC")), Set.of());
        save(1, List.of(campaign, thread, rewrite), Set.of());
        save(2, List.of(removal), Set.of());
        var commitments = ObjectiveCommitments.read(rounds, game, 1);
        commitments.includeWriting(writer);
        var results = new ArrayList<>(List.of(
                qualified(campaign.playerId()),
                qualified(thread.playerId()),
                qualified(rewrite.playerId()),
                qualified(removal.playerId()),
                qualified(writer)));
        var clean = terminal(TerminalState.OUTCOME_APPLIED);
        var stalled = terminal(TerminalState.STALLED);
        assertThat(commitments.verify(clean, results)).containsExactlyInAnyOrderElementsOf(results);
        assertThatThrownBy(() -> commitments.verify(stalled, results)).isInstanceOf(IllegalStateException.class);
        results.removeLast();
        assertThatThrownBy(() -> commitments.verify(clean, results)).isInstanceOf(IllegalStateException.class);
        results.add(results.getFirst());
        assertThatThrownBy(() -> commitments.verify(clean, results)).isInstanceOf(IllegalStateException.class);
        results.set(4, qualified(UUID.randomUUID()));
        assertThatThrownBy(() -> commitments.verify(clean, results)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void stalledWriteIsDeniedOnceEvenAfterRecovery() {
        var write = action("FORESIGHT");
        save(1, List.of(), Set.of());
        save(2, List.of(write), Set.of());
        save(3, List.of(), Set.of());
        var stalled = terminal(TerminalState.STALLED);
        var events = mock(FutureEventRepository.class);
        var denial = ObjectiveCommitments.read(rounds, game, 1)
                .deniedWriting(stalled, events)
                .orElseThrow();
        assertThat(ObjectiveCommitments.read(rounds, game, 1).verify(stalled, List.of(denial)))
                .containsExactly(new ObjectiveEvaluation(write.playerId(), event, target, false, Reason.NOT_CLEAN));
        save(2, List.of(write), Set.of(write.envelopeEventId()));
        assertThat(ObjectiveCommitments.read(rounds, game, 1).deniedWriting(stalled, events))
                .isEmpty();
    }

    @Test
    void missingWritingOnACleanEventRequiresEvidenceOfRemoval() {
        var write = action("FORESIGHT");
        save(1, List.of(), Set.of());
        save(2, List.of(write), Set.of());
        save(3, List.of(), Set.of());
        var events = mock(FutureEventRepository.class);
        var resolved = mock(FutureEvent.class);
        given(events.findById(event)).willReturn(resolved);
        var commitments = ObjectiveCommitments.read(rounds, game, 1);
        var clean = new EraResolutionCompleted(
                game, 1, List.of(new TerminalResolution(event, 0, TerminalState.OUTCOME_APPLIED, UUID.randomUUID())));
        assertThat(commitments.deniedWriting(clean, events))
                .contains(new ObjectiveEvaluation(write.playerId(), event, target, false, Reason.TARGET_REMOVED));
        given(resolved.isEligible(target)).willReturn(true);
        assertThatThrownBy(() -> commitments.deniedWriting(clean, events)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void missingRoundCannotMasqueradeAsAQuietEra() {
        save(1, List.of(), Set.of());
        save(2, List.of(), Set.of());
        given(rounds.lock(new Coordinate(game, 1, 3))).willReturn(Handoff.EMPTY);
        assertThatThrownBy(() -> ObjectiveCommitments.read(rounds, game, 1)).isInstanceOf(IllegalStateException.class);
        save(3, List.of(action("OBSCURE")), Set.of());
        assertThat(ObjectiveCommitments.read(rounds, game, 1).verify(terminal(TerminalState.STALLED), List.of()))
                .isEmpty();
    }

    @Test
    void cancelledRewriteHasOneDenialAndCannotQualify() {
        var action = action("REWRITE");
        save(1, List.of(action), Set.of(action.envelopeEventId()));
        save(2, List.of(), Set.of());
        save(3, List.of(), Set.of());
        var commitments = ObjectiveCommitments.read(rounds, game, 1);
        var result = terminal(TerminalState.OUTCOME_APPLIED);
        assertThat(commitments.verify(result, List.of()))
                .containsExactly(new ObjectiveEvaluation(action.playerId(), event, target, false, Reason.CANCELLED));
        var unexpected = List.of(qualified(action.playerId()));
        assertThatThrownBy(() -> commitments.verify(result, unexpected)).isInstanceOf(IllegalStateException.class);
    }
}
