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
        jdbc.sql("""
                INSERT INTO round_game_state(game_id,two_slot) VALUES (?,true)
                ON CONFLICT(game_id) DO UPDATE SET two_slot=true
                """).param(gameId).update();
    }

    @Override
    public boolean isTwoSlot(UUID gameId) {
        return jdbc.sql("SELECT EXISTS(SELECT 1 FROM round_game_state WHERE game_id = ? AND two_slot)")
                .param(gameId)
                .query(Boolean.class)
                .single();
    }

    @Override
    public void retireThrough(UUID gameId, int eraNumber) {
        jdbc.sql("""
                INSERT INTO round_game_state(game_id,retired_through) VALUES (?,?)
                ON CONFLICT(game_id) DO UPDATE
                SET retired_through=GREATEST(round_game_state.retired_through,excluded.retired_through)
                """).params(gameId, eraNumber).update();
        jdbc.sql("DELETE FROM round_handoff WHERE game_id=? AND era_number<=?")
                .params(gameId, eraNumber)
                .update();
    }

    @Override
    public Handoff lock(Coordinate coordinate) {
        // A restricted request can precede the public mode selection. Serialize cleanup with both.
        jdbc.sql("INSERT INTO round_game_state(game_id) VALUES (?) ON CONFLICT DO NOTHING")
                .param(coordinate.gameId())
                .update();
        int retired = jdbc.sql("SELECT retired_through FROM round_game_state WHERE game_id=? FOR UPDATE")
                .param(coordinate.gameId())
                .query(Integer.class)
                .single();
        if (coordinate.eraNumber() <= retired) {
            return Handoff.RETIRED;
        }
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
