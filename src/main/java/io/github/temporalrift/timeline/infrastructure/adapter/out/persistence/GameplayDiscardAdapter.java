package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Collectors;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.domain.port.out.GameplayDiscard;

@Component
@Profile("!in-memory")
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
class GameplayDiscardAdapter implements GameplayDiscard {

    private final JdbcClient jdbc;
    private final String tableCatalog;

    GameplayDiscardAdapter(JdbcClient jdbc) throws IOException {
        this.jdbc = jdbc;
        tableCatalog =
                new ClassPathResource("operations/gameplay-tables.sql").getContentAsString(StandardCharsets.UTF_8);
    }

    // Only the database supplies these schema-qualified, quoted identifiers. They cannot be bind parameters.
    private List<String> gameplayTables() {
        return jdbc.sql(tableCatalog).query(String.class).list();
    }

    @Override
    public boolean isClean() {
        var tables = gameplayTables();
        if (tables.isEmpty()) {
            return true;
        }
        var rows = tables.stream().map(table -> "SELECT 1 FROM " + table).collect(Collectors.joining(" UNION ALL "));
        return jdbc.sql("SELECT NOT EXISTS (" + rows + ")").query(Boolean.class).single();
    }

    @Override
    @Transactional
    public void discardAll() {
        var tables = gameplayTables();
        if (!tables.isEmpty()) {
            jdbc.sql("TRUNCATE TABLE " + String.join(", ", tables) + " RESTART IDENTITY CASCADE")
                    .update();
        }
    }
}
