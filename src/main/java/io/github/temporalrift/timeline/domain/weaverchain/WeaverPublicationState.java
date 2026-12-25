package io.github.temporalrift.timeline.domain.weaverchain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.github.temporalrift.timeline.domain.event.ReplayEvidence;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;

/** Per-era connection revisions and the evidence required before scoring. */
public record WeaverPublicationState(
        Map<Integer, Connection> connections, List<Integer> closed, Map<Integer, ReplayEvidence> replay) {
    public WeaverPublicationState {
        connections = Map.copyOf(connections);
        closed = List.copyOf(closed);
        replay = Map.copyOf(replay);
    }

    public WeaverPublicationState() {
        this(Map.of(), List.of(), Map.of());
    }

    public ReplayEvidence evidence(int era) {
        return replay.getOrDefault(era, ReplayEvidence.EMPTY);
    }

    public WeaverPublicationState recordEvidence(int era, ReplayEvidence evidence) {
        if (closed.contains(era)) {
            throw new IllegalStateException("Replay evidence after scoring manifest closed");
        }
        var updated = new HashMap<>(replay);
        updated.put(era, evidence);
        return new WeaverPublicationState(connections, closed, updated);
    }

    public record Connection(long revision, WeaverConnectionStatePublished value) {}

    public WeaverPublicationState connect(WeaverConnectionStatePublished value) {
        var before = connections.get(value.eraNumber());
        if (before != null && before.value().equals(value)) {
            return this;
        }
        var changed = new HashMap<>(connections);
        changed.put(
                value.eraNumber(), new Connection(before == null ? 1 : Math.incrementExact(before.revision()), value));
        return new WeaverPublicationState(changed, closed, replay);
    }

    public WeaverPublicationState close(int era) {
        if (closed.contains(era)) {
            return this;
        }
        var eras = new ArrayList<>(closed);
        eras.add(era);
        return new WeaverPublicationState(connections, eras, replay);
    }
}
