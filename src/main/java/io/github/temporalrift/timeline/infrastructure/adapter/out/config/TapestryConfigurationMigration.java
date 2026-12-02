package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
class TapestryConfigurationMigration {

    TapestryConfigurationMigration(Environment environment) {
        if (Binder.get(environment)
                .bind(TapestryRulesProperties.RETIRED_KEY, String.class)
                .isBound()) {
            throw new IllegalStateException(TapestryRulesProperties.MIGRATION);
        }
    }
}
