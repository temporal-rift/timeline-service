package io.github.temporalrift.timeline.application.command;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.never;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import io.github.temporalrift.timeline.domain.event.FutureEventDrafted;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;
import io.github.temporalrift.timeline.domain.futureevent.Outcome;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort.Writing;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.ProbabilityRulesPort;

@ExtendWith(MockitoExtension.class)
class FulfillmentGuardTest {
    private final UUID game = UUID.randomUUID();
    private final UUID event = UUID.randomUUID();
    private final UUID player = UUID.randomUUID();
    private final UUID target = UUID.randomUUID();
    private final UUID fixed = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final Writing armed = new Writing(player, event, target, 61);

    @Mock
    FutureEventEraIndexPort index;

    @Mock
    FutureEventRepository events;

    @Mock
    ProbabilityRulesPort rules;

    private FulfillmentGuard guard;

    @BeforeEach
    void setUp() {
        guard = new FulfillmentGuard(index, events, rules);
    }

    @Test
    void restoresMinimumWithFixedSurvivorAndConsumesOnlyOnce() {
        var board = board(55, 24, 21);
        board.sealOutcome(fixed);
        given(index.writing(game, 2))
                .willReturn(Optional.of(armed), Optional.of(new Writing(player, event, target, null)));
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        guard.afterShifts(game, 2, board, weights(61, 24, 15));
        assertThat(board.outcomes()).extracting(Outcome::probability).containsExactly(61, 24, 15);
        then(index).should().saveWriting(game, 2, new Writing(player, event, target, null));
        then(events).should().append(any(), any());

        var later = board(55, 24, 21);
        guard.afterShifts(game, 2, later, weights(61, 24, 15));
        assertThat(later.outcomes()).extracting(Outcome::probability).containsExactly(55, 24, 21);
    }

    @Test
    void infeasibleRestorationConsumesGuardWithoutChangingWeights() {
        var board = board(55, 40, 5);
        board.sealOutcome(fixed);
        given(index.writing(game, 2)).willReturn(Optional.of(armed));
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        guard.afterShifts(game, 2, board, weights(61, 24, 15));
        assertThat(board.outcomes()).extracting(Outcome::probability).containsExactly(55, 40, 5);
        then(index).should().saveWriting(game, 2, new Writing(player, event, target, null));
        then(events).shouldHaveNoInteractions();
    }

    @Test
    void erasedTargetCannotBeRestored() {
        var board = FutureEvent.replay(
                event,
                List.of(new FutureEventDrafted(
                        event,
                        List.of(
                                new Outcome(target, "erased", 0, false, true),
                                new Outcome(fixed, "fixed", 60),
                                new Outcome(other, "other", 40)))));
        given(index.writing(game, 2)).willReturn(Optional.of(armed));
        guard.afterShifts(game, 2, board, weights(61, 24, 15));
        assertThat(board.outcomes()).extracting(Outcome::probability).containsExactly(0, 60, 40);
        then(index).should(never()).saveWriting(any(), anyInt(), any());
        then(events).shouldHaveNoInteractions();
    }

    @Test
    void stalledTargetCannotBeRestored() {
        var board = board(55, 24, 21);
        board.markStalled();
        guard.afterShifts(game, 2, board, weights(61, 24, 15));
        assertThat(board.outcomes()).extracting(Outcome::probability).containsExactly(55, 24, 21);
        then(index).shouldHaveNoInteractions();
        then(events).shouldHaveNoInteractions();
    }

    @Test
    void voidedWritingCannotRestorePreviouslyCascadedTarget() {
        var board = board(55, 24, 21);
        given(index.writing(game, 2)).willReturn(Optional.of(armed.voidWriting()));
        guard.afterShifts(game, 2, board, weights(61, 24, 15));
        assertThat(board.outcomes()).extracting(Outcome::probability).containsExactly(55, 24, 21);
        then(index).should(never()).saveWriting(any(), anyInt(), any());
        then(events).shouldHaveNoInteractions();
    }

    @Test
    void sealedTargetCannotBeRestored() {
        var board = board(55, 24, 21);
        board.sealOutcome(target);
        given(index.writing(game, 2)).willReturn(Optional.of(armed));
        given(rules.probabilityFloor()).willReturn(0);
        given(rules.probabilityCeiling()).willReturn(90);
        guard.afterShifts(game, 2, board, weights(61, 24, 15));
        assertThat(board.outcomes()).extracting(Outcome::probability).containsExactly(55, 24, 21);
        then(index).should().saveWriting(game, 2, new Writing(player, event, target, null));
        then(events).shouldHaveNoInteractions();
    }

    private FutureEvent board(int a, int b, int c) {
        return FutureEvent.replay(event, List.of(new FutureEventDrafted(event, weights(a, b, c))));
    }

    private List<Outcome> weights(int a, int b, int c) {
        return List.of(
                new Outcome(target, "written", a), new Outcome(fixed, "fixed", b), new Outcome(other, "other", c));
    }
}
