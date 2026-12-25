package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

import io.github.temporalrift.timeline.domain.execution.InvalidExecutionRulesException;

/** Execution context validation for the faction bet window. */
class BalanceRuleSwitchesTest {

    private static final Validator VALIDATOR =
            Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    void betWindowDefaultsToRoundTwoAndRejectsValuesOutsideOneToThree() {
        var window = new ExecutionRulesBinding<>(FactionBetWindowRulesProperties.class, "game.rules", VALIDATOR);
        assertThat(window.bind(Map.of()).factionBetLatestRound()).isEqualTo(2);
        assertThat(window.bind(Map.of("game.rules.faction-bet-latest-round", "3"))
                        .factionBetLatestRound())
                .isEqualTo(3);
        for (var invalid : new String[] {"0", "4"}) {
            var rules = Map.of("game.rules.faction-bet-latest-round", invalid);
            assertThatThrownBy(() -> window.bind(rules))
                    .isInstanceOf(InvalidExecutionRulesException.class)
                    .hasMessageContaining("game.rules.faction-bet-latest-round");
        }
    }
}
