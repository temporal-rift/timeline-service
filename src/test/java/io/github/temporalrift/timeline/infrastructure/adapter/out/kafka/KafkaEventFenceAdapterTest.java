package io.github.temporalrift.timeline.infrastructure.adapter.out.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.github.temporalrift.timeline.infrastructure.adapter.out.persistence.EventFenceJpaRepository;

class KafkaEventFenceAdapterTest {

    private static final String TOPIC = "game.events";
    private static final TopicPartition RESTRICTED = new TopicPartition("game.round-resolution", 0);
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final EventFenceJpaRepository repository = mock(EventFenceJpaRepository.class);
    private final Admin admin = mock(Admin.class);

    @Test
    @DisplayName("a capture records the broker end offset and fences records below it")
    void capture_recordsTheEndOffset() {
        givenEndOffsets(5L);
        givenStoredFence(5L);

        var fence = new KafkaEventFenceAdapter(repository, () -> admin);
        fence.capture();

        assertThat(fence.isFenced(TOPIC, 0, 4L)).isTrue();
        assertThat(fence.isFenced(TOPIC, 0, 5L)).isFalse();
        verify(admin)
                .listOffsets(argThat(request ->
                        request.size() == 2 && request.containsKey(PARTITION) && request.containsKey(RESTRICTED)));
        verify(repository).advance(RESTRICTED.topic(), 0, 17L);
        assertThat(fence.isFenced(RESTRICTED.topic(), 0, 16L)).isTrue();
        assertThat(fence.isFenced(RESTRICTED.topic(), 0, 17L)).isFalse();
    }

    @Test
    @DisplayName("a missing topic fences nothing")
    void capture_missingTopic_fencesNothing() throws Exception {
        var failing = mock(KafkaFuture.class);
        when(failing.get(anyLong(), any())).thenThrow(new ExecutionException(new UnknownTopicOrPartitionException()));
        var described = mock(DescribeTopicsResult.class);
        when(described.topicNameValues()).thenReturn(Map.of(TOPIC, failing));
        when(admin.describeTopics(List.of(TOPIC, "game.round-resolution"))).thenReturn(described);

        var fence = new KafkaEventFenceAdapter(repository, () -> admin);
        fence.capture();

        assertThat(fence.isFenced(TOPIC, 0, 0L)).isFalse();
        verify(admin, never()).listOffsets(anyMap());
    }

    @Test
    @DisplayName("a broker that cannot report the end offsets fails the capture")
    void capture_brokerFailure_fails() {
        givenPartitions();
        var failing = new KafkaFutureImpl<ListOffsetsResultInfo>();
        failing.completeExceptionally(new TimeoutException("listOffsets"));
        when(admin.listOffsets(anyMap())).thenReturn(new ListOffsetsResult(Map.of(PARTITION, failing)));

        var fence = new KafkaEventFenceAdapter(repository, () -> admin);

        assertThatThrownBy(fence::capture)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Could not record the event fence");
    }

    @Test
    @DisplayName("the fence is loaded from storage on first use")
    void isFenced_loadsFromStorage() {
        givenStoredFence(3L);

        var fence = new KafkaEventFenceAdapter(repository, () -> admin);

        assertThat(fence.isFenced(TOPIC, 0, 2L)).isTrue();
        assertThat(fence.isFenced(TOPIC, 0, 3L)).isFalse();
    }

    private void givenStoredFence(long nextOffset) {
        var stored = List.of(offset(PARTITION, nextOffset), offset(RESTRICTED, 17L));
        when(repository.findAllProjectedBy()).thenReturn(stored);
    }

    private static EventFenceJpaRepository.Offset offset(TopicPartition partition, long nextOffset) {
        var offset = mock(EventFenceJpaRepository.Offset.class);
        when(offset.getTopic()).thenReturn(partition.topic());
        when(offset.getPartitionNumber()).thenReturn(partition.partition());
        when(offset.getNextOffset()).thenReturn(nextOffset);
        return offset;
    }

    private void givenEndOffsets(long endOffset) {
        givenPartitions();
        var info = new ListOffsetsResultInfo(endOffset, 0L, Optional.empty());
        when(admin.listOffsets(anyMap()))
                .thenReturn(new ListOffsetsResult(Map.of(
                        PARTITION,
                        KafkaFuture.completedFuture(info),
                        RESTRICTED,
                        KafkaFuture.completedFuture(new ListOffsetsResultInfo(17L, 0L, Optional.empty())))));
    }

    private void givenPartitions() {
        var partitionInfo = mock(TopicPartitionInfo.class);
        when(partitionInfo.partition()).thenReturn(0);
        var description = mock(TopicDescription.class);
        when(description.partitions()).thenReturn(List.of(partitionInfo));
        var described = mock(DescribeTopicsResult.class);
        when(described.topicNameValues())
                .thenReturn(Map.of(
                        TOPIC,
                        KafkaFuture.completedFuture(description),
                        RESTRICTED.topic(),
                        KafkaFuture.completedFuture(description)));
        when(admin.describeTopics(List.of(TOPIC, "game.round-resolution"))).thenReturn(described);
    }
}
