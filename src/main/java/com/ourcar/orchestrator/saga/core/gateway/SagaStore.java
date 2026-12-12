package com.ourcar.orchestrator.saga.core.gateway;

import com.ourcar.orchestrator.saga.core.entity.Saga;
import com.ourcar.orchestrator.saga.core.event.SagaCommand;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SagaStore {
    Optional<Saga> find(UUID sagaId);
    boolean processed(UUID messageId);
    boolean commit(Saga saga, long expectedVersion, UUID inbound, List<SagaCommand> commands, Instant retainUntil);
}
