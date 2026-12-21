package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import io.github.temporalrift.timeline.domain.port.out.RoundHandoffPort;

@Component
@Profile("!in-memory")
class JdbcRoundHandoffAdapter implements RoundHandoffPort {
    private final JdbcClient jdbc;
    private final ObjectMapper mapper;

    JdbcRoundHandoffAdapter(JdbcClient jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    @Override
    public void selectTwoSlot(UUID gameId) {
        jdbc.sql("INSERT INTO two_slot_game(game_id) VALUES (?) ON CONFLICT DO NOTHING")
                .param(gameId)
                .update();
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return jdbc.sql("SELECT EXISTS(SELECT 1 FROM two_slot_game WHERE game_id = ?)")
                .param(gameId)
                .query(Boolean.class)
                .single();
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        jdbc.sql("INSERT INTO round_handoff(game_id,era_number,round_number) VALUES (?,?,?) ON CONFLICT DO NOTHING")
                .params(coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber())
                .update();
        return jdbc.sql("SELECT state FROM round_handoff "
                        + "WHERE game_id = ? AND era_number = ? AND round_number = ? FOR UPDATE")
                .params(coordinate.gameId(), coordinate.eraNumber(), coordinate.roundNumber())
                .query((row, index) -> {
                    var json = row.getString("state");
                    return json == null ? Handoff.EMPTY : mapper.readValue(json, Handoff.class);
                })
                .single();
    }

    @Override
    public void save(Coordinate coordinate, Handoff state) {
        jdbc.sql("UPDATE round_handoff SET state = ? WHERE game_id = ? AND era_number = ? AND round_number = ?")
                .params(
                        mapper.writeValueAsString(state),
                        coordinate.gameId(),
                        coordinate.eraNumber(),
                        coordinate.roundNumber())
                .update();
    }
}
