package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import java.util.List;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** Reject ineffective overrides before accepting rounds. */
@Component
final class RetiredWeaverRules {
    RetiredWeaverRules(Environment environment) {
        var binder = Binder.get(environment);
        for (var key : List.of(
                "game.rules.tapestry-absorbs-chain-conflict",
                "game.rules.tapestry.protection",
                "game.rules.paradox.chain-conflict",
                "game.rules.paradox.fate-contradiction",
                "game.rules.victory.weaver-chain-length",
                "game.rules.probability.thread-shift")) {
            if (binder.bind(key, String.class).isBound()) {
                throw new IllegalStateException("Remove retired Timeline rule " + key
                        + ". Weaver protection and scoring follow the objective rules."
                        + " Only the matching Thread bonus uses game.rules.probability.objective-mark-thread-shift.");
            }
        }
    }
}
