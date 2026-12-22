package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;

@Entity
@Table(name = "simulation_event_fence")
@IdClass(EventFenceEntity.Key.class)
class EventFenceEntity {
    record Key(String topic, int partitionNumber) {}

    @Id
    private String topic;

    @Id
    private int partitionNumber;

    private long nextOffset;
}
