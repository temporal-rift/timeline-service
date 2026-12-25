package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import io.github.temporalrift.timeline.domain.port.out.ParadoxDetectionRulesPort;

/** Controls the response to an erased pending chain link. */
@ConfigurationProperties("game.rules.paradox")
public record ParadoxRulesProperties(@DefaultValue("true") boolean chainConflict)
        implements ParadoxDetectionRulesPort {}
