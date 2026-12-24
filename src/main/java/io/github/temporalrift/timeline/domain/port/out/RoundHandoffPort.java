package io.github.temporalrift.timeline.domain.port.out;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.port.out.RoundActionBufferPort.BufferedAction;

public interface RoundHandoffPort {
    void selectTwoSlot(UUID gameId);

    void retireThrough(UUID gameId, int eraNumber);

    boolean isTwoSlot(UUID gameId);

    /** Serializes public and restricted arrivals until the caller's transaction commits. */
    Handoff lock(Coordinate coordinate);

    void save(Coordinate coordinate, Handoff state);

    record Coordinate(UUID gameId, int eraNumber, int roundNumber) {
        public static final String REPLAY_CONSUMER = "futureevent.round-replay";

        /** Stable identity shared with single-slot replay claims from before durable handoffs. */
        public UUID replayId() {
            return UUID.nameUUIDFromBytes(
                    (gameId + "/" + eraNumber + "/" + roundNumber).getBytes(StandardCharsets.UTF_8));
        }
    }

    record FrozenRound(List<BufferedAction> actions, Set<UUID> cancelled) {
        public FrozenRound {
            actions = List.copyOf(actions);
            cancelled = Set.copyOf(cancelled);
        }
    }

    record Handoff(boolean closed, FrozenRound input, boolean settled, boolean resolutionRequested) {
        public static final Handoff EMPTY = new Handoff(false, null, false, false);
        public static final Handoff PROCESSED = new Handoff(true, null, true, false);
        public static final Handoff RETIRED = new Handoff(true, null, true, true);

        public Handoff requestResolution() {
            return resolutionRequested ? this : new Handoff(closed, input, settled, true);
        }

        public Handoff finish() {
            // The private replay needs the original plan until the era retires.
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
