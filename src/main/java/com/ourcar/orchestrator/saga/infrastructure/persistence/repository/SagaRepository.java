package com.ourcar.orchestrator.saga.infrastructure.persistence.repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SagaRepository {
    Optional<String> findSnapshot(UUID sagaId);
    boolean processed(UUID messageId);
    boolean commit(State state, long expectedVersion, UUID inbound, List<PendingMessage> commands,
                   Instant retainUntil, Instant timerExpiresAt);
    List<UUID> duePayments(Instant now, int limit);
    List<String> dueOutbox(Instant now, int limit);
    Optional<Lease> lease(String key, Instant now);
    void finish(String key, String lease);

    record State(UUID id, String status, long version, String snapshot, Instant paymentDeadline, Instant expiresAt) {
        @Override
        public String toString() {
            return "State[id=" + id + ", status=" + status + ", version=" + version + "]";
        }
    }

    record PendingMessage(UUID messageId, UUID sagaId, String type, Instant timestamp, String body) {
        @Override
        public String toString() {
            return "PendingMessage[id=" + messageId + ", type=" + type + "]";
        }
    }

    record Lease(String key, String lease, UUID sagaId, UUID id, String type, String body) {
        @Override
        public String toString() {
            return "Lease[id=" + id + ", type=" + type + "]";
        }
    }
}
