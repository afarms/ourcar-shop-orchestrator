package com.ourcar.orchestrator.saga.infrastructure.persistence.adapter;

import com.ourcar.orchestrator.saga.infrastructure.persistence.mapper.SagaSnapshotCodec;

import com.ourcar.orchestrator.saga.core.entity.Saga;
import com.ourcar.orchestrator.saga.core.event.SagaCommand;
import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.*;

@Repository
@Profile("local")
class LocalSagaStore implements SagaStore {
    private final SagaSnapshotCodec snapshots;
    private final Map<UUID, StoredSaga> states = new HashMap<>();
    private final Set<UUID> inbox = new HashSet<>();
    private final List<SagaCommand> outbox = new ArrayList<>();

    LocalSagaStore(SagaSnapshotCodec snapshots) {
        this.snapshots = snapshots;
    }

    @Override
    public synchronized Optional<Saga> find(UUID sagaId) {
        return Optional.ofNullable(states.get(sagaId)).map(state -> snapshots.read(state.snapshot()));
    }

    @Override
    public synchronized boolean processed(UUID messageId) {
        return inbox.contains(messageId);
    }

    @Override
    public synchronized boolean commit(Saga saga, long expectedVersion, UUID inbound, List<SagaCommand> commands,
                                       Instant retainUntil) {
        var existing = states.get(saga.id());
        if ((existing == null ? 0 : existing.version()) != expectedVersion || inbox.contains(inbound)) {
            return false;
        }
        states.put(saga.id(), new StoredSaga(saga.version(), snapshots.write(saga)));
        if (inbound != null) {
            inbox.add(inbound);
        }
        outbox.addAll(commands);
        return true;
    }

    private record StoredSaga(long version, String snapshot) {}
}
