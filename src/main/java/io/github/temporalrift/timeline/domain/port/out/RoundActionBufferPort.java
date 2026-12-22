package io.github.temporalrift.timeline.domain.port.out;

import java.util.List;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.futureevent.CardGrade;

/**
 * Driven port for the round-scoped action buffer: every {@code CardPlayed}/
 * {@code SpecialActionPlayed} consumed during a round is recorded here without applying its effect. At
 * {@code ActionRoundClosed}, the whole round is read back once and replayed in priority-tier order in a single
 * in-process pass — the buffer is never updated after being written, and every "last card"/"pending" concept the
 * old per-message-dispatch model needed a durable port for is now a value computed once over this list, local to
 * that one replay call.
 */
public interface RoundActionBufferPort {

    void save(UUID gameId, int eraNumber, int roundNumber, BufferedAction action);

    /** Returned in no particular order; a round's actions resolve simultaneously. */
    List<BufferedAction> findByRound(UUID gameId, int eraNumber, int roundNumber);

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

    /**
     * A buffered, not-yet-applied round action. {@code cardType} is populated for {@code CARD_PLAYED} only;
     * {@code specialAction} for {@code SPECIAL_ACTION_PLAYED} only. {@code cardInstanceId}/{@code sourceOutcomeId}/
     * {@code targetPlayerId} are populated only when the originating payload carries them (see
     * {@code CardPlayedPayload}/{@code SpecialActionPlayedPayload}). {@code targetEventIds} is populated only for
     * a list-mode {@code CardPlayed} (currently only SCAN's grade-sized multi-event selection); empty for every
     * scalar- or player-targeting action, including a scalar-mode SCAN — never {@code null}, so callers can test
     * {@code isEmpty()} without a null check. {@code targetPlayerIds} holds Nullify's complete selection;
     * it is immutable and empty for other actions. {@code grade} is populated for {@code CARD_PLAYED} only, from the
     * originating {@code CardPlayedPayload}'s grade; {@code null} for {@code SPECIAL_ACTION_PLAYED}, which carries
     * no grade. {@code envelopeEventId} correlates the action with its originating record.
     */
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
            List<UUID> targetPlayerIds,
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
                List<UUID> targetPlayerIds,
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
                    targetPlayerIds,
                    grade,
                    envelopeEventId,
                    null,
                    null);
        }

        public BufferedAction {
            targetEventIds = targetEventIds == null ? List.of() : List.copyOf(targetEventIds);
            targetPlayerIds = targetPlayerIds == null ? List.of() : List.copyOf(targetPlayerIds);
        }
    }
}
