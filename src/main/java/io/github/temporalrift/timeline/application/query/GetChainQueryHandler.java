package io.github.temporalrift.timeline.application.query;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import io.github.temporalrift.timeline.application.port.in.GetChainUseCase;
import io.github.temporalrift.timeline.domain.membership.NotGameParticipantException;
import io.github.temporalrift.timeline.domain.membership.NotWeaverException;
import io.github.temporalrift.timeline.domain.port.out.EraPlayersPort;
import io.github.temporalrift.timeline.domain.port.out.FutureEventEraIndexPort;
import io.github.temporalrift.timeline.domain.port.out.GameMembershipPort;
import io.github.temporalrift.timeline.domain.weaverchain.ChainNotFoundException;

/**
 * Resolves the gated chain read in visibility order: participation first so outsiders learn
 * nothing, then faction, then chain existence.
 */
@Service
class GetChainQueryHandler implements GetChainUseCase {

    private final GameMembershipPort memberships;
    private final FutureEventEraIndexPort index;
    private final EraPlayersPort eraPlayers;

    GetChainQueryHandler(GameMembershipPort memberships, FutureEventEraIndexPort index, EraPlayersPort eraPlayers) {
        this.memberships = memberships;
        this.index = index;
        this.eraPlayers = eraPlayers;
    }

    @Override
    @Transactional(readOnly = true)
    public Result get(UUID gameId, UUID playerId) {
        var membership = memberships.find(gameId, playerId).orElseThrow(() -> new NotGameParticipantException(gameId));
        if (!membership.faction().isWeaver()) {
            throw new NotWeaverException();
        }
        var state = eraPlayers
                .findLatestEraNumber(gameId)
                .flatMap(era -> index.readConnections(gameId, era))
                .filter(connections -> playerId.equals(connections.lineage().playerId()))
                .filter(connections -> connections.pending() != null
                        || !connections.lineage().active().isEmpty())
                .orElseThrow(() -> new ChainNotFoundException(gameId, playerId));
        var lineage = state.lineage();
        // Confirmations extend both lists. A restart resets the active suffix and advances its offset.
        int offset = lineage.history().size() - lineage.active().size();
        var key = "weaver:" + gameId + ":" + playerId + ":" + offset;
        return new Result(
                UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)),
                lineage.active(),
                state.pending(),
                state.guarded());
    }
}
