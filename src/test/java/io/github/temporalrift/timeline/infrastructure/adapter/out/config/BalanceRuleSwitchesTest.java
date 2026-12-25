package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import io.github.temporalrift.timeline.domain.execution.InvalidExecutionRulesException;

/** Execution context validation for the faction bet window. */
class BalanceRuleSwitchesTest {

    private final ApplicationContextRunner context =
            new ApplicationContextRunner().withUserConfiguration(RetiredWeaverRules.class);

    @ParameterizedTest
    @ValueSource(
            strings = {
                "game.rules.tapestry-absorbs-chain-conflict=true",
                "game.rules.tapestry.protection=BLOCKS_ERASURE",
                "game.rules.paradox.chain-conflict=false",
                "game.rules.paradox.fate-contradiction=true",
                "game.rules.victory.weaver-chain-length=4",
                "game.rules.probability.thread-shift=0"
            })
    void refusesRetiredRules(String property) {
        context.withPropertyValues(property)
                .run(application ->
                        assertThat(application.getStartupFailure()).hasStackTraceContaining(property.split("=")[0]));
    }

    @Test
    void acceptsMatchingThreadBonus() {
        context.withPropertyValues("game.rules.probability.objective-mark-thread-shift=5")
                .run(application -> assertThat(application).hasNotFailed());
    }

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
