package io.github.temporalrift.timeline.domain.weaverchain;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

import io.github.temporalrift.timeline.domain.event.EraOpeningPublished;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation;
import io.github.temporalrift.timeline.domain.event.ObjectiveEvaluation.Reason;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Link;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Target;
import io.github.temporalrift.timeline.domain.event.WeaverConnectionStatePublished.Theme;
import io.github.temporalrift.timeline.domain.futureevent.FutureEvent;

/** One objective era. Only the confirmed lineage crosses an era boundary. */
public record WeaverConnections(
        Lineage lineage,
        Map<UUID, Print> cards,
        List<UUID> matches,
        Target pending,
        TapestryState tapestry,
        ObjectiveEvaluation failure) {
    public enum TapestryState {
        AVAILABLE,
        ARMED,
        SPENT;

        TapestryState release() {
            return this == ARMED ? SPENT : this;
        }
    }

    public enum ThreadStatus {
        LIVE,
        CANCELLED,
        TARGET_REMOVED
    }

    public record Print(Theme theme, List<Theme> successors) {
        public Print {
            successors = List.copyOf(successors);
            if (successors.size() != 2 || successors.getFirst() == successors.getLast() || successors.contains(theme)) {
                throw new IllegalArgumentException("Invalid successor themes");
            }
        }
    }

    public record Lineage(UUID playerId, List<Link> history, List<Link> active, List<Theme> successors) {
        public static final Lineage EMPTY = new Lineage(null, List.of(), List.of(), List.of());

        public Lineage {
            history = List.copyOf(history);
            active = List.copyOf(active);
            successors = List.copyOf(successors);
        }

        boolean available(UUID eventId) {
            return active.stream().noneMatch(link -> link.eventId().equals(eventId));
        }

        Lineage confirm(Link link, Print card, boolean matching) {
            var next = matching ? append(active, link) : List.of(link);
            return new Lineage(playerId, append(history, link), next, card.successors());
        }

        private static List<Link> append(List<Link> links, Link link) {
            return Stream.concat(links.stream(), Stream.of(link)).toList();
        }
    }

    public WeaverConnections {
        Objects.requireNonNull(tapestry);
        if (tapestry == TapestryState.ARMED && pending == null) {
            throw new IllegalArgumentException("Only an unspent Tapestry can guard a pending link");
        }
        cards = Map.copyOf(cards);
        matches = List.copyOf(matches);
    }

    public static WeaverConnections open(Lineage prior, EraOpeningPublished opening, Map<UUID, Print> cards) {
        var matchingEvents = opening.events().stream()
                .filter(event -> event.outcomes().stream().anyMatch(EraOpeningPublished.Branch::eligible))
                .map(EraOpeningPublished.Event::eventId)
                .filter(prior::available)
                .filter(eventId ->
                        prior.successors().contains(cards.get(eventId).theme()))
                .toList();
        return atOpening(prior, cards, matchingEvents);
    }

    public static WeaverConnections atOpening(Lineage prior, Map<UUID, Print> cards, List<UUID> matchingEvents) {
        var activeLineage = prior.active().isEmpty() ? Lineage.EMPTY : prior;
        return new WeaverConnections(activeLineage, cards, matchingEvents, null, TapestryState.AVAILABLE, null);
    }

    public Optional<WeaverConnectionStatePublished> snapshot(UUID game, int era) {
        if (lineage.playerId() == null) {
            return Optional.empty();
        }
        return Optional.of(new WeaverConnectionStatePublished(
                game,
                era,
                lineage.playerId(),
                lineage.history(),
                lineage.active(),
                lineage.successors(),
                matches,
                pending));
    }

    public WeaverConnections thread(UUID player, Target target, ThreadStatus status) {
        if (pending != null || !lineage.available(target.eventId()) || !owns(player)) {
            return this;
        }
        if (status != ThreadStatus.LIVE) {
            var reason = status == ThreadStatus.CANCELLED ? Reason.CANCELLED : Reason.TARGET_REMOVED;
            return failedLink(player, target, reason);
        }
        var owner = lineage.playerId() == null ? new Lineage(player, List.of(), List.of(), List.of()) : lineage;
        return new WeaverConnections(owner, cards, matches, target, tapestry, null);
    }

    private boolean owns(UUID player) {
        return lineage.playerId() == null || lineage.playerId().equals(player);
    }

    public WeaverConnections move(UUID player, Target target) {
        if (pending == null || !owns(player) || !lineage.available(target.eventId())) {
            return this;
        }
        return new WeaverConnections(lineage, cards, matches, target, tapestry.release(), null);
    }

    public boolean tapestryUsed() {
        return tapestry != TapestryState.AVAILABLE;
    }

    public boolean guarded() {
        return tapestry == TapestryState.ARMED;
    }

    public WeaverConnections arm(UUID player) {
        if (tapestryUsed()
                || pending == null
                || !owns(player)
                || lineage.active().size() < 2) {
            return this;
        }
        return new WeaverConnections(lineage, cards, matches, pending, TapestryState.ARMED, null);
    }

    public boolean protects(UUID event, UUID outcome) {
        return guarded() && new Target(event, outcome).equals(pending);
    }

    public WeaverConnections disarm() {
        return guarded() ? new WeaverConnections(lineage, cards, matches, pending, TapestryState.SPENT, failure) : this;
    }

    public WeaverConnections invalidate(Target erased) {
        if (!erased.equals(pending)) {
            return this;
        }
        return failedLink(lineage.playerId(), pending, Reason.TARGET_REMOVED);
    }

    private WeaverConnections failedLink(UUID player, Target target, Reason reason) {
        return new WeaverConnections(
                lineage, cards, matches, null, tapestry.release(), evaluation(player, target, reason));
    }

    public record Settlement(WeaverConnections state, List<ObjectiveEvaluation> evaluations) {}

    public Settlement settleWithoutDraw() {
        if (pending == null) {
            return new Settlement(this, Stream.ofNullable(failure).toList());
        }
        return finish(lineage, Reason.NOT_CLEAN);
    }

    public Settlement settleDraw(int era, FutureEvent event) {
        var reason = judge(event);
        var next = lineage;
        if (reason == Reason.QUALIFIED || reason == Reason.RESTART_INELIGIBLE) {
            var id = pending.eventId();
            next = lineage.confirm(new Link(id, pending.outcomeId(), era), cards.get(id), matches.contains(id));
        }
        return finish(next, reason);
    }

    private Settlement finish(Lineage next, Reason reason) {
        var state = new WeaverConnections(next, cards, matches, null, tapestry.release(), null);
        return new Settlement(state, List.of(evaluation(lineage.playerId(), pending, reason)));
    }

    private Reason judge(FutureEvent event) {
        if (!event.isEligible(pending.outcomeId())) {
            return Reason.TARGET_REMOVED;
        }
        if (!event.isLeadingEligible(pending.outcomeId())) {
            return Reason.NOT_LEADING;
        }
        return matches.isEmpty() || matches.contains(pending.eventId()) ? Reason.QUALIFIED : Reason.RESTART_INELIGIBLE;
    }

    private static ObjectiveEvaluation evaluation(UUID player, Target target, Reason reason) {
        return new ObjectiveEvaluation(
                player, target.eventId(), target.outcomeId(), reason == Reason.QUALIFIED, reason);
    }
}
