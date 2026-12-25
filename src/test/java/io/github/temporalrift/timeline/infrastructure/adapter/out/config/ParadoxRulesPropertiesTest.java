package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.Optional;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

import io.github.temporalrift.timeline.domain.port.out.ExecutionRules;
import io.github.temporalrift.timeline.domain.port.out.ParadoxDetectionRulesPort;

/** The chain policy is served from the execution context when available. */
class ParadoxRulesPropertiesTest {
    private static final String CONTEST = "game.rules.paradox.detonate-contests-stabilize";
    private static final String CHAIN_CONFLICT = "game.rules.paradox.chain-conflict";
    private static final Validator VALIDATOR =
            Validation.buildDefaultValidatorFactory().getValidator();

    private final ExecutionRulesBinding<ParadoxRulesProperties> binding =
            new ExecutionRulesBinding<>(ParadoxRulesProperties.class, "game.rules.paradox", VALIDATOR);

    @Test
    void chainConflictIsOnUnlessSwitchedOff() {
        assertThat(binding.bind(Map.of()).chainConflict()).isTrue();
        assertThat(binding.bind(Map.of(CHAIN_CONFLICT, "false")).chainConflict())
                .isFalse();
    }

    @Test
    void aContextServesItsOwnSwitches() {
        var context = new ExecutionRules.Rules("p".repeat(64), Map.of(CHAIN_CONFLICT, "false"));
        ExecutionRules active = () -> Optional.of(context);
        var deployment = new ParadoxRulesProperties(true);

        var detection = ExecutionRulesBinding.servedFrom(ParadoxDetectionRulesPort.class, active, binding, deployment);

        assertThat(detection.chainConflict()).isFalse();
    }
}
