package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "weaver_publication")
class WeaverPublicationEntity {
    @Id
    @Column(name = "game_id")
    private UUID gameId;

    @Column(name = "payload", columnDefinition = "text")
    private String payload;

    String payload() {
        return payload;
    }

    void update(String value) {
        payload = value;
    }
}
