package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import io.github.temporalrift.timeline.domain.port.out.TapestryRulesPort;
import io.github.temporalrift.timeline.domain.weaverchain.TapestryProtection;

@ConfigurationProperties(TapestryRulesProperties.PREFIX)
public record TapestryRulesProperties(
        @DefaultValue("CONFLICT_STANDS") TapestryProtection protection) implements TapestryRulesPort {

    static final String PREFIX = "game.rules.tapestry";
    static final String RETIRED_KEY = "game.rules.tapestry-absorbs-chain-conflict";
    static final String MIGRATION =
            "Replace " + RETIRED_KEY + " with " + PREFIX + ".protection (false = CONFLICT_STANDS, true = ABSORBS)";
}
