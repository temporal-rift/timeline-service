package io.github.temporalrift.timeline.infrastructure.adapter.out.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Optional;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import io.github.temporalrift.timeline.domain.execution.InvalidExecutionRulesException;
import io.github.temporalrift.timeline.domain.port.out.ExecutionRules;
import io.github.temporalrift.timeline.domain.port.out.TapestryRulesPort;
import io.github.temporalrift.timeline.domain.weaverchain.TapestryProtection;

/** Execution context overrides for Tapestry and the faction bet window. */
class BalanceRuleSwitchesTest {

    private static final Validator VALIDATOR =
            Validation.buildDefaultValidatorFactory().getValidator();

    private final ExecutionRulesBinding<TapestryRulesProperties> tapestry =
            new ExecutionRulesBinding<>(TapestryRulesProperties.class, "game.rules.tapestry", VALIDATOR);

    @Test
    void tapestryKeepsTheConflictUnlessConfiguredToAbsorbIt() {
        assertThat(tapestry.bind(Map.of()).protection()).isEqualTo(TapestryProtection.CONFLICT_STANDS);
        assertThat(tapestry.bind(Map.of("game.rules.tapestry.protection", "ABSORBS"))
                        .protection())
                .isEqualTo(TapestryProtection.ABSORBS);
        assertThat(ExecutionRulesBinding.requiredKeys(TapestryRulesProperties.class, "game.rules.tapestry"))
                .isEmpty();
    }

    @Test
    void retiredTapestryKeyFailsStartupAndNamesTheReplacement() {
        new ApplicationContextRunner()
                .withUserConfiguration(TapestryConfigurationMigration.class)
                .withPropertyValues("game.rules.tapestry-absorbs-chain-conflict=true")
                .run(context -> assertThat(context.getStartupFailure())
                        .hasStackTraceContaining("game.rules.tapestry-absorbs-chain-conflict")
                        .hasStackTraceContaining("game.rules.tapestry.protection"));
    }

    @Test
    void aContextServesItsOwnTapestryRule() {
        var context =
                new ExecutionRules.Rules("t".repeat(64), Map.of("game.rules.tapestry.protection", "BLOCKS_ERASURE"));
        ExecutionRules active = () -> Optional.of(context);

        var port = ExecutionRulesBinding.servedFrom(
                TapestryRulesPort.class,
                active,
                tapestry,
                new TapestryRulesProperties(TapestryProtection.CONFLICT_STANDS));

        assertThat(port.protection()).isEqualTo(TapestryProtection.BLOCKS_ERASURE);
    }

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
