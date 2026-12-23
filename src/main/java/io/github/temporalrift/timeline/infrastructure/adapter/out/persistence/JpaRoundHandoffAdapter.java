package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;

@Component
@Profile("!in-memory")
class JpaRoundHandoffAdapter implements RoundHandoffPort {
    private final RoundHandoffJpaRepository handoffs;
    private final ObjectMapper mapper;
    private final RoundGameJpaRepository games;
    private final ProcessedEventJpaRepository processed;

    JpaRoundHandoffAdapter(
            RoundHandoffJpaRepository handoffs,
            RoundGameJpaRepository games,
            ObjectMapper mapper,
            ProcessedEventJpaRepository processed) {
        this.processed = processed;
        this.handoffs = handoffs;
        this.games = games;
        this.mapper = mapper;
    }

    @Override
    public void selectTwoSlot(UUID gameId) {
        games.selectTwoSlot(gameId);
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return games.existsByGameIdAndTwoSlotTrue(gameId);
    }

    @Override
    @Transactional
    public void retireThrough(UUID gameId, int eraNumber) {
        games.retireThrough(gameId, eraNumber);
        handoffs.deleteThrough(gameId, eraNumber);
    }

    @Override
    @Transactional
    public Handoff lock(Coordinate coordinate) {
        // A restricted request can precede the public mode selection. Serialize cleanup with both.
        games.ensureGame(coordinate.gameId());
        int retired =
                games.findLockedByGameId(coordinate.gameId()).orElseThrow().retiredThrough();
        if (coordinate.eraNumber() <= retired) {
            return Handoff.RETIRED;
        }
        handoffs.ensureHandoff(coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber());
        return handoffs.findByGameIdAndEraNumberAndRoundNumber(
                        coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber())
                .map(RoundHandoffJpaRepository.StoredState::state)
                .map(json -> mapper.readValue(json, Handoff.class))
                .orElseGet(() -> processed.existsByEventIdAndConsumer(coordinate.replayId(), Coordinate.REPLAY_CONSUMER)
                        ? Handoff.PROCESSED
                        : Handoff.EMPTY);
    }

    @Override
    public void save(Coordinate coordinate, Handoff state) {
        handoffs.saveState(
                coordinate.gameId(),
                coordinate.eraNumber(),
                coordinate.roundNumber(),
                mapper.writeValueAsString(state));
    }
}
