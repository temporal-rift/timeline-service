package io.github.temporalrift.timeline.domain.port.out;

/** Policy for an erased pending link in the chain saga. */
public interface ParadoxDetectionRulesPort {

    boolean chainConflict();
}
