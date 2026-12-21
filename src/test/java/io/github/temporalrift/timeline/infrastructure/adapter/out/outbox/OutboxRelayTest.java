package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.Mockito.never;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.Message;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import io.github.temporalrift.timeline.infrastructure.adapter.out.outbox.OutboxEventJpaRepository.Delivery;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock
    OutboxEventJpaRepository repository;

    @Mock
    KafkaTemplate<String, Object> kafkaTemplate;

    @Spy
    ObjectMapper objectMapper = JsonMapper.builder().findAndAddModules().build();

    @InjectMocks
    OutboxRelay relay;

    @Test
    void sweepIsBounded() {
        var delivery = new Delivery(pending("{}"), UUID.randomUUID());
        given(repository.claimNext()).willReturn(Optional.of(delivery));
        given(kafkaTemplate.send(any(Message.class))).willReturn(CompletableFuture.completedFuture(null));
        given(repository.confirm(delivery)).willReturn(true);
        relay.relay();
        then(repository).should(times(OutboxRelay.MAX_PER_SWEEP)).confirm(delivery);
    }

    @Test
    void interruptStopsTheSweepWithoutConfirming() {
        var delivery = new Delivery(pending("{}"), UUID.randomUUID());
        given(repository.claimNext()).willReturn(Optional.of(delivery));
        given(kafkaTemplate.send(any(Message.class))).willAnswer(invocation -> {
            Thread.currentThread().interrupt();
            return new CompletableFuture<>();
        });
        try {
            relay.relay();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            then(repository).should().claimNext();
            then(repository).should(never()).confirm(any());
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"not-json", "{}"})
    void malformedRowOrBrokerFailureDoesNotBlockAnotherGame(String headers) {
        var bad = new Delivery(pending(headers), UUID.randomUUID());
        var other = new Delivery(
                OutboxEventEntity.pending(UUID.randomUUID(), "timeline.events", "game-2", "{}", "{}", Instant.EPOCH),
                UUID.randomUUID());
        given(repository.claimNext())
                .willReturn(Optional.of(bad))
                .willReturn(Optional.of(other))
                .willReturn(Optional.empty());
        var sends = given(kafkaTemplate.send(any(Message.class)));
        if ("{}".equals(headers)) {
            sends = sends.willThrow(new IllegalStateException("broker unavailable"));
        }
        sends.willReturn(CompletableFuture.completedFuture(null));
        given(repository.confirm(other)).willReturn(true);
        relay.relay();
        then(repository).should(never()).confirm(bad);
        then(repository).should().confirm(other);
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
        var firstAttempt = new Delivery(row, UUID.randomUUID());
        var retry = new Delivery(row, UUID.randomUUID());
        given(repository.claimNext())
                .willReturn(Optional.of(firstAttempt))
                .willReturn(Optional.empty())
                .willReturn(Optional.of(retry))
                .willReturn(Optional.empty());
        given(repository.confirm(retry)).willReturn(true);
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
        then(repository).should(never()).confirm(firstAttempt);
        then(repository).should().confirm(retry);
    }
}
