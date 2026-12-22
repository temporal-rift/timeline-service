package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import jakarta.persistence.EntityManager;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.domain.port.out.GameplayDiscard;

@Component
@Profile("!in-memory")
@ConditionalOnProperty(name = "game.simulation.enabled", havingValue = "true")
class GameplayDiscardAdapter implements GameplayDiscard {

    private final EntityManager entityManager;

    GameplayDiscardAdapter(EntityManager entityManager) {
        this.entityManager = entityManager;
    }

    // Table names come from pg_tables and are quoted identifiers, never caller input.
    @SuppressWarnings("java:S2077")
    @Override
    public boolean isClean() {
        var tables = gameplayTables();
        if (tables.isEmpty()) {
            return true;
        }
        var anyRow = tables.stream()
                .map(table -> "SELECT 1 FROM " + quote(table))
                .collect(Collectors.joining(" UNION ALL "));
        return Boolean.FALSE.equals(entityManager
                .createNativeQuery("SELECT EXISTS (" + anyRow + ")", Boolean.class)
                .getSingleResult());
    }

    /** Every table of the schema except the control state and the migration history holds gameplay state. */
    @SuppressWarnings("java:S2077")
    @Override
    @Transactional
    public void discardAll() {
        var tables = gameplayTables();
        if (!tables.isEmpty()) {
            entityManager
                    .createNativeQuery("TRUNCATE TABLE "
                            + tables.stream()
                                    // Match the relay's event-before-claim lock order during concurrent confirmation.
                                    .sorted(Comparator.comparing("outbox_delivery_claim"::equals))
                                    .map(GameplayDiscardAdapter::quote)
                                    .collect(Collectors.joining(", "))
                            + " RESTART IDENTITY CASCADE")
                    .executeUpdate();
        }
    }

    private static String quote(String table) {
        return "\"" + table.replace("\"", "\"\"") + "\"";
    }

    private List<String> gameplayTables() {
        return entityManager.createNativeQuery("""
                        SELECT tablename FROM pg_tables
                        WHERE schemaname = current_schema()
                          AND tablename NOT LIKE 'simulation!_%' ESCAPE '!'
                          AND tablename NOT LIKE 'databasechangelog%'
                        ORDER BY tablename
                        """, String.class).getResultList();
    }
}
