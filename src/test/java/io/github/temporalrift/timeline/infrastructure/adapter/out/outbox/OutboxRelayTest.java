package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.times;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.Message;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock(answer = Answers.CALLS_REAL_METHODS)
    OutboxEventJpaRepository repository;

    @Mock
    KafkaTemplate<String, Object> kafkaTemplate;

    @Spy
    ObjectMapper objectMapper = JsonMapper.builder().findAndAddModules().build();

    @InjectMocks
    OutboxRelay relay;

    @Test
    void confirmedSendMarksTheLockedRowSent() {
        var row = pending("{}");
        given(repository.unfinishedIds()).willReturn(List.of(row.id()));
        given(repository.lockHead(row.id())).willReturn(Optional.of(row));
        given(kafkaTemplate.send(any(Message.class))).willReturn(CompletableFuture.completedFuture(null));
        relay.relay();
        assertThat(row.status()).isEqualTo(OutboxStatus.SENT);
    }

    @Test
    void lockedOrOutOfOrderRowsCannotSend() {
        var id = UUID.randomUUID();
        given(repository.unfinishedIds()).willReturn(List.of(id));
        given(repository.lockHead(id)).willReturn(Optional.empty());
        relay.relay();
        then(kafkaTemplate).shouldHaveNoInteractions();
    }

    @Test
    void malformedRowRemainsUnfinished() {
        var row = pending("not-json");
        given(repository.unfinishedIds()).willReturn(List.of(row.id()));
        given(repository.lockHead(row.id())).willReturn(Optional.of(row));
        relay.relay();
        then(kafkaTemplate).shouldHaveNoInteractions();
        assertThat(row.status()).isEqualTo(OutboxStatus.PENDING);
    }

    private static OutboxEventEntity pending(String headers) {
        return OutboxEventEntity.pending(UUID.randomUUID(), "timeline.events", "game-1", headers, "{}", Instant.EPOCH);
    }

    @Test
    @DisplayName("a failed send is retried with the stored payload — consequential erasures are not recomputed")
    void relay_retryAfterFailedSend_republishesTheStoredPayloadUnchanged() {
        var id = UUID.randomUUID();
        var erased = UUID.randomUUID();
        var template = """
                {"gameId":"%s","eraNumber":1,"eventId":"%s","winningOutcomeId":"%s",\
                "finalProbabilities":[],"consequentialErasures":["%s"]}""";
        var payload = template.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), erased);
        var row = OutboxEventEntity.pending(id, "timeline.events", "game-1", "{}", payload, Instant.EPOCH);
        given(repository.unfinishedIds()).willReturn(List.of(id));
        given(repository.lockHead(id)).willReturn(Optional.of(row));
        given(kafkaTemplate.send(any(Message.class)))
                .willThrow(new IllegalStateException("broker unavailable"))
                .willReturn(CompletableFuture.completedFuture(null));

        relay.relay();
        relay.relay();

        var sent = ArgumentCaptor.forClass(Message.class);
        then(kafkaTemplate).should(times(2)).send(sent.capture());
        Map<Object, Object> first =
                Map.copyOf((Map<?, ?>) sent.getAllValues().get(0).getPayload());
        Map<Object, Object> retried =
                Map.copyOf((Map<?, ?>) sent.getAllValues().get(1).getPayload());
        assertThat(retried).isEqualTo(first).containsEntry("consequentialErasures", List.of(erased.toString()));
        assertThat(row.status()).isEqualTo(OutboxStatus.SENT);
    }
}
