package io.github.temporalrift.timeline.domain.port.out;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import io.github.temporalrift.timeline.domain.futureevent.CardGrade;

public interface RoundHandoffPort {
    void retireThrough(UUID gameId, int eraNumber);

    /** Serializes public and restricted arrivals until the caller's transaction commits. */
    Handoff lock(Coordinate coordinate);

    void save(Coordinate coordinate, Handoff state);

    record Coordinate(UUID gameId, int eraNumber, int roundNumber) {}

    enum ActionKind {
        CARD_PLAYED,
        SPECIAL_ACTION_PLAYED
    }

    enum ForesightMode {
        WRITE,
        WRITE_AND_PREVIEW,
        PREVIEW_ONLY,
        RESERVE;

        public boolean allowedIn(int round, boolean finalEra) {
            return switch (this) {
                case WRITE -> round == 1 || round == 2;
                case WRITE_AND_PREVIEW, PREVIEW_ONLY -> round == 1 && !finalEra;
                case RESERVE -> round == 2 && !finalEra;
            };
        }
    }

    record Reservation(UUID catalogEventId, int catalogOutcomeIndex) {}

    record SlotTarget(UUID playerId, ActionKind kind) {}

    /** An immutable slot of the restricted plan. The slot identity also keys the cancellation mask. */
    record BufferedAction(
            ActionKind kind,
            String cardType,
            String specialAction,
            UUID playerId,
            UUID cardInstanceId,
            UUID targetEventId,
            List<UUID> targetEventIds,
            UUID sourceOutcomeId,
            UUID targetOutcomeId,
            UUID targetPlayerId,
            List<SlotTarget> nullifyTargets,
            CardGrade grade,
            UUID envelopeEventId,
            ForesightMode foresightMode,
            Reservation reservation) {
        public BufferedAction(
                ActionKind kind,
                String cardType,
                String specialAction,
                UUID playerId,
                UUID cardInstanceId,
                UUID targetEventId,
                List<UUID> targetEventIds,
                UUID sourceOutcomeId,
                UUID targetOutcomeId,
                UUID targetPlayerId,
                List<SlotTarget> nullifyTargets,
                CardGrade grade,
                UUID envelopeEventId) {
            this(
                    kind,
                    cardType,
                    specialAction,
                    playerId,
                    cardInstanceId,
                    targetEventId,
                    targetEventIds,
                    sourceOutcomeId,
                    targetOutcomeId,
                    targetPlayerId,
                    nullifyTargets,
                    grade,
                    envelopeEventId,
                    null,
                    null);
        }

        public BufferedAction {
            targetEventIds = targetEventIds == null ? List.of() : List.copyOf(targetEventIds);
            nullifyTargets = nullifyTargets == null ? List.of() : List.copyOf(nullifyTargets);
        }
    }

    record FrozenRound(List<BufferedAction> actions, Set<UUID> cancelled) {
        public FrozenRound {
            actions = List.copyOf(actions);
            cancelled = Set.copyOf(cancelled);
        }

        /** Resolve all selections simultaneously, including those from cancelled Nullify cards. */
        public static Set<UUID> cancellationsFor(List<BufferedAction> actions) {
            var targets = actions.stream()
                    .flatMap(action -> action.nullifyTargets().stream())
                    .collect(Collectors.toSet());
            return actions.stream()
                    .filter(action -> targets.contains(new SlotTarget(action.playerId(), action.kind())))
                    .map(BufferedAction::envelopeEventId)
                    .collect(Collectors.toUnmodifiableSet());
        }
    }

    record Handoff(boolean closed, FrozenRound input, boolean settled, boolean resolutionRequested) {
        public static final Handoff EMPTY = new Handoff(false, null, false, false);
        public static final Handoff RETIRED = new Handoff(true, null, true, true);

        public Handoff requestResolution() {
            return resolutionRequested ? this : new Handoff(closed, input, settled, true);
        }

        public Handoff finish() {
            if (!ready()) {
                throw new IllegalStateException("Settlement requires the public close and private plan");
            }
            return new Handoff(true, input, true, resolutionRequested);
        }

        public Handoff close() {
            return closed ? this : new Handoff(true, input, false, resolutionRequested);
        }

        public Handoff receive(FrozenRound round) {
            return settled || input != null ? this : new Handoff(closed, round, false, resolutionRequested);
        }

        public boolean ready() {
            return closed && input != null && !settled;
        }
    }
}
