package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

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

    private record MaintenanceStatements(String checkSql, String discardSql) {}

    private Optional<MaintenanceStatements> statements() {
        return jdbc.sql(tableCatalog).query(MaintenanceStatements.class).optional();
    }

    @Override
    public boolean isClean() {
        return statements()
                .map(commands ->
                        jdbc.sql(commands.checkSql()).query(Boolean.class).single())
                .orElse(true);
    }

    @Override
    @Transactional
    public void discardAll() {
        statements().ifPresent(commands -> jdbc.sql(commands.discardSql()).update());
    }
}
