package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.domain.port.out.ProcessedEventPort;

@Repository
@Profile("!in-memory")
class JpaProcessedEventAdapter implements ProcessedEventPort {

    private final ProcessedEventJpaRepository events;

    JpaProcessedEventAdapter(ProcessedEventJpaRepository events) {
        this.events = events;
    }

    /**
     * Insert-first claim: {@code ON CONFLICT DO NOTHING} makes the claim atomic under concurrent duplicate delivery, so
     * an {@code exists}-then-{@code save} race cannot let two deliveries both proceed.
     */
    @Override
    @Transactional
    public boolean claim(UUID eventId, String consumer) {
        return events.claim(eventId, consumer) == 1;
    }
}
