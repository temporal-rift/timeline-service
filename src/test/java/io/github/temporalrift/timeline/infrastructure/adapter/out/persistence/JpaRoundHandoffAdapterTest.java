package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Coordinate;
import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort.Handoff;

class JpaRoundHandoffAdapterTest {

    private final UUID game = UUID.randomUUID();
    private final RoundGameJpaRepository games = mock(RoundGameJpaRepository.class);
    private final RoundHandoffJpaRepository handoffs = mock(RoundHandoffJpaRepository.class);
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final JpaRoundHandoffAdapter adapter = new JpaRoundHandoffAdapter(handoffs, games, mapper);

    @Test
    void uninitializedRoundStartsEmpty() {
        given(games.findLockedByGameId(game)).willReturn(Optional.of(new RoundGameJpaRepository.Retirement(0)));
        given(handoffs.findByGameIdAndEraNumberAndRoundNumber(game, 1, 1))
                .willReturn(Optional.of(new RoundHandoffJpaRepository.StoredState(null)));

        assertThat(adapter.lock(new Coordinate(game, 1, 1))).isEqualTo(Handoff.EMPTY);
    }

    @Test
    void restoreUsesTheDurableRoundState() {
        given(games.findLockedByGameId(game)).willReturn(Optional.of(new RoundGameJpaRepository.Retirement(1)));
        var state = Handoff.EMPTY.requestResolution();
        given(handoffs.findByGameIdAndEraNumberAndRoundNumber(game, 2, 1))
                .willReturn(Optional.of(new RoundHandoffJpaRepository.StoredState(mapper.writeValueAsString(state))));

        assertThat(adapter.lock(new Coordinate(game, 2, 1))).isEqualTo(state);
        assertThat(adapter.lock(new Coordinate(game, 1, 1))).isEqualTo(Handoff.RETIRED);
    }
}
