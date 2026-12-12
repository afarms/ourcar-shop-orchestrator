package com.ourcar.orchestrator.saga.core.gateway;

import com.ourcar.orchestrator.saga.core.event.SagaCommand.Type;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SagaWorkGateway {
    List<UUID> duePayments(Instant now, int limit);
    List<String> dueOutbox(Instant now, int limit);
    Optional<LeasedMessage> lease(String key, Instant now);
    void finish(LeasedMessage message);

    record LeasedMessage(String key, String lease, UUID sagaId, UUID id, Type type, String body) {
        @Override
        public String toString() {
            return "LeasedMessage[id=" + id + ", type=" + type + "]";
        }
    }
}
