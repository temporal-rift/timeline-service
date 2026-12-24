package io.github.temporalrift.timeline.application.command;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.event.EraResolutionCompleted;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.TerminalResolution.TerminalState;
import io.github.temporalrift.timeline.domain.port.out.FutureEventRepository;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;
import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.ForesightMode;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;

/** Read the restricted commitments independently of the evaluators before publishing the era. */
public final class ObjectiveCommitments {
    private final Set<UUID> actors = new HashSet<>();
    private BufferedAction write;
    private final Map<UUID, BufferedAction> cancelled = new HashMap<>();

    public static ObjectiveCommitments read(RoundHandoffPort handoffs, UUID game, int era) {
        var commitments = new ObjectiveCommitments();
        for (int round = 1; round <= 3; round++) {
            var state = handoffs.lock(new Coordinate(game, era, round));
            if (!state.settled() || state.input() == null) {
                throw new IllegalStateException("Missing settled round at objective settlement");
            }
            commitments.include(state.input());
        }
        return commitments;
    }

    private void include(FrozenRound round) {
        for (var action : round.actions()) {
            if (isCommitment(action)) {
                if (round.cancelled().contains(action.envelopeEventId())) {
                    cancelled.putIfAbsent(action.playerId(), action);
                } else {
                    actors.add(action.playerId());
                    if ("FORESIGHT".equals(action.specialAction())) {
                        write = action;
                    }
                }
            }
        }
    }

    private static boolean isCommitment(BufferedAction action) {
        return switch (action.specialAction()) {
            case "ANNIHILATE", "RALLY", "MOMENTUM", "REWRITE", "THREAD" -> true;
            case "FORESIGHT" ->
                action.foresightMode() == ForesightMode.WRITE
                        || action.foresightMode() == ForesightMode.WRITE_AND_PREVIEW;
            case null, default -> false;
        };
    }

    /** A frozen WRITE can arrive after an earlier stall or erasure prevented the writing from taking effect. */
    Optional<ObjectiveEvaluation> deniedWriting(EraResolutionCompleted result, FutureEventRepository events) {
        if (write == null) {
            return Optional.empty();
        }
        var terminal = result.terminalResolutions().stream()
                .filter(t -> t.eventId().equals(write.targetEventId()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Missing terminal for committed writing"));
        Reason reason;
        if (terminal.terminalState() != TerminalState.OUTCOME_APPLIED) {
            reason = Reason.NOT_CLEAN;
        } else if (!events.findById(write.targetEventId()).isEligible(write.targetOutcomeId())) {
            reason = Reason.TARGET_REMOVED;
        } else {
            throw new IllegalStateException("Missing writing for eligible commitment");
        }
        return Optional.of(new ObjectiveEvaluation(
                write.playerId(), write.targetEventId(), write.targetOutcomeId(), false, reason));
    }

    public void includeWriting(UUID player) {
        // A reservation can become a current writing before the first round.
        actors.add(player);
    }

    public List<ObjectiveEvaluation> verify(EraResolutionCompleted result, List<ObjectiveEvaluation> evaluated) {
        var expected = new HashSet<>(actors);
        expected.addAll(cancelled.keySet());
        var remaining = new HashSet<>(expected);
        var all = new ArrayList<>(evaluated);
        for (var evaluation : evaluated) {
            if (!remaining.remove(evaluation.playerId())) {
                throw new IllegalStateException("Unexpected or duplicate objective evaluation");
            }
            if (evaluation.qualified()
                    && (!actors.contains(evaluation.playerId())
                            || result.terminalResolutions().stream()
                                    .noneMatch(t -> t.eventId().equals(evaluation.eventId())
                                            && t.terminalState() == TerminalState.OUTCOME_APPLIED))) {
                throw new IllegalStateException("Qualification without a clean committed result");
            }
        }
        for (var player : remaining) {
            if (actors.contains(player)) {
                throw new IllegalStateException("Missing objective evaluation");
            }
            var action = cancelled.get(player);
            all.add(new ObjectiveEvaluation(
                    player, action.targetEventId(), action.targetOutcomeId(), false, Reason.CANCELLED));
        }
        all.sort(Comparator.comparing(ObjectiveEvaluation::playerId));
        return List.copyOf(all);
    }
}
