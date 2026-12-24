package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.Lineage;
import io.github.temporalrift.timeline.domain.weaverchain.WeaverConnections.TapestryState;

class JpaFutureEventEraIndexAdapterTest {

    private final UUID game = UUID.randomUUID();
    private final ObjectiveEraJpaRepository objectives = mock(ObjectiveEraJpaRepository.class);
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final JpaFutureEventEraIndexAdapter index = new JpaFutureEventEraIndexAdapter(
            mock(FutureEventEraIndexJpaRepository.class), objectives, mock(ObjectiveGameJpaRepository.class), mapper);

    @Test
    void persistsAndRestoresSpentProtectionWithOneState() {
        var spent = new WeaverConnections(Lineage.EMPTY, Map.of(), List.of(), null, TapestryState.SPENT, null);
        var json = mapper.writeValueAsString(spent);
        given(objectives.saveConnections(game, 2, json)).willReturn(1);
        given(objectives.findByGameIdAndEraNumber(game, 2, ObjectiveEraJpaRepository.Connections.class))
                .willReturn(Optional.of(new ObjectiveEraJpaRepository.Connections(json)));

        index.saveConnections(game, 2, spent);

        assertThat(mapper.readTree(json).required("tapestry").asString()).isEqualTo("SPENT");
        assertThat(index.connections(game, 2)).contains(spent);
    }

    @Test
    void refusesToSaveConnectionsOutsideAnOpenEra() {
        var opening = WeaverConnections.atOpening(Lineage.EMPTY, Map.of(), List.of());

        assertThatThrownBy(() -> index.saveConnections(game, 2, opening))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("open era");
    }
}
