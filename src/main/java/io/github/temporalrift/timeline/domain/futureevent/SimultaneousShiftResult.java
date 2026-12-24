package io.github.temporalrift.timeline.domain.futureevent;

import java.util.List;

/**
 * Events in persistence order and measurements aligned with the input shifts. Direct gains measure only
 * positive Push or Swing destination movement against the phase opening, before combining effects.
 */
public record SimultaneousShiftResult(List<Object> events, List<Boolean> movedAlone, List<Integer> directGains) {

    public SimultaneousShiftResult {
        events = List.copyOf(events);
        movedAlone = List.copyOf(movedAlone);
        directGains = List.copyOf(directGains);
    }
}
