package io.github.temporalrift.timeline.infrastructure.adapter.out.outbox;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.messaging.Message;
import org.springframework.modulith.events.EventExternalizationConfiguration;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Configuration(proxyBeanMethods = false)
@Profile("!in-memory")
class TimelineExternalization {
    private final ObjectMapper mapper;

    TimelineExternalization(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Bean
    static EventExternalizationConfiguration routing(ObjectProvider<ObjectMapper> mappers) {
        return EventExternalizationConfiguration.externalizing()
                .select(EventExternalizationConfiguration.annotatedAsExternalized())
                .mapping(TimelinePublication.class, publication -> publication.message(mappers.getObject()))
                .build();
    }

    /** Spring republishes the return value synchronously so scheduling joins the original transaction. */
    @EventListener(condition = "#root.args[0].headers.containsKey('spring.cloud.stream.sendto.destination')")
    @Transactional(propagation = Propagation.MANDATORY)
    public TimelinePublication capture(Message<?> message) {
        return new TimelinePublication(
                message.getHeaders().get("gameId", String.class),
                message.getHeaders(),
                mapper.writeValueAsString(message.getPayload()));
    }
}
