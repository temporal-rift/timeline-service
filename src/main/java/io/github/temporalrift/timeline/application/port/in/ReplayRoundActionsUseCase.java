package io.github.temporalrift.timeline.application.port.in;

import java.util.UUID;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;

/** Correlates the public close and private plans in either delivery order. */
public interface ReplayRoundActionsUseCase {

    void retireThrough(UUID gameId, int eraNumber);

    void endGame(UUID gameId);

    void receive(Coordinate coordinate, FrozenRound input);

    void requestResolution(UUID gameId, int eraNumber);

    void replay(UUID gameId, int eraNumber, int roundNumber);
}
