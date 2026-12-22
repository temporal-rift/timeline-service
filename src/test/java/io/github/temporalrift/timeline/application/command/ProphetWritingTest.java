package io.github.temporalrift.timeline.application.command;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.never;

import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ForesightWritingStateChanged;
import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.OutcomeApplied;
import io.github.temporalrift.timeline.domain.event.TerminalResolution;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Reservation;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.TimelineEventPublisher;

@ExtendWith(MockitoExtension.class)
class ProphetWritingTest {
    private final UUID game = UUID.randomUUID();
    private final UUID event = UUID.randomUUID();
    private final UUID player = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final Writing writing = new Writing(player, event, target, null);

    @Mock
    FutureEventEraIndexPort index;

    @Mock
    FutureEventRepository events;

    @Mock
    TimelineEventPublisher publisher;

    private ProphetWriting prophet;

    @BeforeEach
    void setUp() {
        prophet = new ProphetWriting(index, events, publisher, Clock.systemUTC());
    }

    @Test
    void tiedLeaderQualifiesEvenWhenDifferentBranchWins() {
        var outcomes = List.of(new Outcome(target, "written", 50), new Outcome(other, "winner", 50));
        var board = FutureEvent.replay(
                event,
                List.of(
                        new FutureEventDrafted(event, outcomes),
                        new OutcomeApplied(game, 2, event, other, outcomes, List.of())));
        given(index.writing(game, 2)).willReturn(Optional.of(writing));
        given(events.findById(event)).willReturn(board);

        assertThat(prophet.evaluate(result(TerminalState.OUTCOME_APPLIED, other)))
                .contains(new ObjectiveEvaluation(player, event, target, true, Reason.QUALIFIED));
        then(publisher).shouldHaveNoInteractions();
    }

    @Test
    void stalledWritingIsVoidedPrivatelyEvenIfStillLeading() {
        var board = FutureEvent.replay(
                event,
                List.of(new FutureEventDrafted(
                        event, List.of(new Outcome(target, "written", 60), new Outcome(other, "other", 40)))));
        given(index.writing(game, 2)).willReturn(Optional.of(writing));
        given(events.findById(event)).willReturn(board);

        assertThat(prophet.evaluate(result(TerminalState.STALLED, null)))
                .contains(new ObjectiveEvaluation(player, event, target, false, Reason.NOT_CLEAN));
        then(index).should().saveWriting(game, 2, writing.voidWriting());
        then(publisher)
                .should()
                .publish(argThat(message -> message.payload() instanceof ForesightWritingStateChanged state
                        && state.playerId().equals(player)
                        && state.state() == ForesightWritingStateChanged.State.VOIDED));
    }

    @Test
    void finalEraRejectsFutureReservation() {
        given(index.objectiveEras(game)).willReturn(5);
        var catalog = UUID.randomUUID();
        prophet.reserve(game, 5, player, catalog, 1);
        then(index).should(never()).reserve(game, 5, new FutureEventEraIndexPort.Reservation(player, catalog, 1));
        then(publisher).shouldHaveNoInteractions();
    }

    @Test
    void activationFailsWithCoordinatesWhenAggregateAlreadyHasWriting() {
        var board = FutureEvent.replay(
                event,
                List.of(new FutureEventDrafted(
                        event, List.of(new Outcome(target, "written", 60), new Outcome(other, "other", 40)))));
        board.writeOutcome(other, 1).orElseThrow();
        given(events.findById(event)).willReturn(board);
        var reservation = new Reservation(player, UUID.randomUUID(), 0);

        assertThatThrownBy(() -> prophet.activate(game, 2, reservation, event, target))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(game.toString())
                .hasMessageContaining("era 2")
                .hasMessageContaining(event.toString())
                .hasMessageContaining(target.toString());
        then(publisher).shouldHaveNoInteractions();
        then(index).should(never()).saveWriting(game, 2, writing);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void activationFailsForStalledOrErasedTarget(boolean stalled) {
        var outcomes = stalled
                ? List.of(new Outcome(target, "written", 60), new Outcome(other, "other", 40))
                : List.of(
                        new Outcome(target, "erased", 0, false, true),
                        new Outcome(other, "other", 60),
                        new Outcome(UUID.randomUUID(), "third", 40));
        var board = FutureEvent.replay(event, List.of(new FutureEventDrafted(event, outcomes)));
        if (stalled) {
            board.markStalled();
        }
        given(events.findById(event)).willReturn(board);
        var reservation = new Reservation(player, UUID.randomUUID(), 0);

        assertThatThrownBy(() -> prophet.activate(game, 2, reservation, event, target))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(game.toString())
                .hasMessageContaining(target.toString());
        then(publisher).shouldHaveNoInteractions();
        then(index).should(never()).saveWriting(game, 2, writing);
    }

    @Test
    void erasedWritingCannotQualifyEvenAfterNormalDraw() {
        var outcomes = List.of(
                new Outcome(target, "erased", 0, false, true),
                new Outcome(other, "winner", 60),
                new Outcome(UUID.randomUUID(), "third", 40));
        var board = FutureEvent.replay(
                event,
                List.of(
                        new FutureEventDrafted(event, outcomes),
                        new OutcomeApplied(game, 2, event, other, outcomes, List.of())));
        given(index.writing(game, 2)).willReturn(Optional.of(writing));
        given(events.findById(event)).willReturn(board);
        assertThat(prophet.evaluate(result(TerminalState.OUTCOME_APPLIED, other)))
                .contains(new ObjectiveEvaluation(player, event, target, false, Reason.TARGET_REMOVED));
        then(index).should().saveWriting(game, 2, writing.voidWriting());
    }

    @Test
    void liveNonLeadingWritingDoesNotQualify() {
        var outcomes = List.of(new Outcome(target, "written", 40), new Outcome(other, "winner", 60));
        var board = FutureEvent.replay(
                event,
                List.of(
                        new FutureEventDrafted(event, outcomes),
                        new OutcomeApplied(game, 2, event, target, outcomes, List.of())));
        given(index.writing(game, 2)).willReturn(Optional.of(writing));
        given(events.findById(event)).willReturn(board);
        assertThat(prophet.evaluate(result(TerminalState.OUTCOME_APPLIED, target)))
                .contains(new ObjectiveEvaluation(player, event, target, false, Reason.NOT_LEADING));
        then(publisher).shouldHaveNoInteractions();
    }

    @Test
    void cascadedWritingCannotQualifyEvenWhenLeading() {
        var board = FutureEvent.replay(
                event,
                List.of(new FutureEventDrafted(
                        event, List.of(new Outcome(target, "written", 60), new Outcome(other, "other", 40)))));
        given(index.writing(game, 2)).willReturn(Optional.of(writing));
        given(events.findById(event)).willReturn(board);
        assertThat(prophet.evaluate(result(TerminalState.CASCADED, null)))
                .contains(new ObjectiveEvaluation(player, event, target, false, Reason.NOT_CLEAN));
        then(index).should().saveWriting(game, 2, writing.voidWriting());
    }

    private EraResolutionCompleted result(TerminalState state, UUID winner) {
        return new EraResolutionCompleted(game, 2, List.of(new TerminalResolution(event, 0, state, winner)));
    }
}
