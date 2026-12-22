package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import jakarta.persistence.Column;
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
    @Column(name = "topic")
    private String topic;

    @Id
    @Column(name = "partition_number")
    private int partitionNumber;

    @Column(name = "next_offset")
    private long nextOffset;
}
