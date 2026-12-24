package io.github.temporalrift.timeline.domain.weaverchain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import io.github.temporalrift.timeline.domain.event.ReplayEvidence;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;

/** Snapshots are replaceable. Scoring facts retain their individual envelope identities. */
public record WeaverPublicationState(
        long revision,
        Snapshot snapshot,
        Map<Integer, Connection> connections,
        Map<Integer, List<UUID>> facts,
        List<Integer> closed,
        Map<Integer, ReplayEvidence> replay) {
    public WeaverPublicationState {
        connections = Map.copyOf(connections);
        facts = Map.copyOf(facts);
        closed = List.copyOf(closed);
        replay = replay == null ? Map.of() : Map.copyOf(replay);
    }

    public WeaverPublicationState() {
        this(0, null, Map.of(), Map.of(), List.of(), Map.of());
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
        return new WeaverPublicationState(revision, snapshot, connections, facts, closed, updated);
    }

    public record Connection(long revision, WeaverConnectionStatePublished value) {}

    public record Snapshot(
            UUID chainId, String status, List<UUID> confirmed, WeaverConnectionStatePublished.Target pending) {}

    public WeaverPublicationState connect(WeaverConnectionStatePublished value) {
        var before = connections.get(value.eraNumber());
        if (before != null && before.value().equals(value)) {
            return this;
        }
        var changed = new HashMap<>(connections);
        changed.put(
                value.eraNumber(), new Connection(before == null ? 1 : Math.incrementExact(before.revision()), value));
        return new WeaverPublicationState(revision, snapshot, changed, facts, closed, replay);
    }

    public WeaverPublicationState advance(Snapshot next, int era, UUID scoringFact) {
        var updated = facts;
        if (scoringFact != null && !manifest(era).contains(scoringFact)) {
            if (closed.contains(era)) {
                throw new IllegalStateException("Chain fact after scoring manifest closed");
            }
            var ids = new ArrayList<>(manifest(era));
            ids.add(scoringFact);
            updated = new HashMap<>(facts);
            updated.put(era, List.copyOf(ids));
        }
        long number = next.equals(snapshot) ? revision : Math.incrementExact(revision);
        return new WeaverPublicationState(number, next, connections, updated, closed, replay);
    }

    public List<UUID> manifest(int era) {
        return facts.getOrDefault(era, List.of());
    }

    public WeaverPublicationState close(int era) {
        if (closed.contains(era)) {
            return this;
        }
        var eras = new ArrayList<>(closed);
        eras.add(era);
        return new WeaverPublicationState(revision, snapshot, connections, facts, eras, replay);
    }
}
