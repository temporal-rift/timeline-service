package io.github.temporalrift.timeline.infrastructure.adapter.out.persistence;

import java.util.List;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

public interface EventFenceJpaRepository extends Repository<EventFenceEntity, EventFenceEntity.Key> {
    interface Offset {
        String getTopic();

        int getPartitionNumber();

        long getNextOffset();
    }

    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO simulation_event_fence (topic, partition_number, next_offset)
            VALUES (:topic, :partitionNumber, :nextOffset)
            ON CONFLICT (topic, partition_number) DO UPDATE
            SET next_offset = GREATEST(simulation_event_fence.next_offset, EXCLUDED.next_offset)
            """, nativeQuery = true)
    void advance(String topic, int partitionNumber, long nextOffset);

    @Query("""
            select fence.topic as topic, fence.partitionNumber as partitionNumber, fence.nextOffset as nextOffset
            from EventFenceEntity fence
            """)
    List<Offset> offsets();
}
