package io.github.temporalrift.timeline.application.port.in;

import java.util.UUID;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.FrozenRound;

/**
 * A public close replays a legacy buffer. In two-slot games it joins the restricted input
 * at the round coordinate, so either delivery can complete settlement.
 */
public interface ReplayRoundActionsUseCase {

    void selectTwoSlot(UUID gameId);

    void retireThrough(UUID gameId, int eraNumber);

    void receive(Coordinate coordinate, FrozenRound input);

    void requestResolution(UUID gameId, int eraNumber);

    void replay(UUID gameId, int eraNumber, int roundNumber);
}
