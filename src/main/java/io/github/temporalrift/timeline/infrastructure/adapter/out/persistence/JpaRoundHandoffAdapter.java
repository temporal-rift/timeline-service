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

    JpaRoundHandoffAdapter(RoundHandoffJpaRepository handoffs, ObjectMapper mapper) {
        this.handoffs = handoffs;
        this.mapper = mapper;
    }

    @Override
    public void selectTwoSlot(UUID gameId) {
        handoffs.selectTwoSlot(gameId);
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return handoffs.isTwoSlot(gameId);
    }

    @Override
    @Transactional
    public void retireThrough(UUID gameId, int eraNumber) {
        handoffs.retireThrough(gameId, eraNumber);
        handoffs.deleteThrough(gameId, eraNumber);
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        // A restricted request can precede the public mode selection. Serialize cleanup with both.
        handoffs.ensureGame(coordinate.gameId());
        int retired = handoffs.lockGame(coordinate.gameId());
        if (coordinate.eraNumber() <= retired) {
            return Handoff.RETIRED;
        }
        handoffs.ensureHandoff(coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber());
        return handoffs.lockState(coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber())
                .map(json -> mapper.readValue(json, Handoff.class))
                .orElse(Handoff.EMPTY);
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
