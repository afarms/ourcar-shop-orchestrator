package com.ourcar.orchestrator.saga.infrastructure.persistence.adapter;

import com.ourcar.orchestrator.saga.core.entity.Saga;
import com.ourcar.orchestrator.saga.core.enums.SagaStatus;
import com.ourcar.orchestrator.saga.core.event.SagaCommand;
import com.ourcar.orchestrator.saga.core.event.SagaCommand.Type;
import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway;
import com.ourcar.orchestrator.saga.infrastructure.messaging.SagaEnvelopeCodec;
import com.ourcar.orchestrator.saga.infrastructure.persistence.mapper.SagaSnapshotCodec;
import com.ourcar.orchestrator.saga.infrastructure.persistence.repository.SagaRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Component
@Profile("prod")
public class SagaPersistenceAdapter implements SagaStore, SagaWorkGateway {
    private final SagaRepository repository;
    private final SagaSnapshotCodec snapshots;
    private final SagaEnvelopeCodec envelopes;

    public SagaPersistenceAdapter(SagaRepository repository, SagaSnapshotCodec snapshots, SagaEnvelopeCodec envelopes) {
        this.repository = repository;
        this.snapshots = snapshots;
        this.envelopes = envelopes;
    }

    @Override
    public Optional<Saga> find(UUID sagaId) {
        return repository.findSnapshot(sagaId).map(snapshots::read);
    }

    @Override
    public boolean processed(UUID messageId) {
        return repository.processed(messageId);
    }

    @Override
    public boolean commit(Saga saga, long expectedVersion, UUID inbound, List<SagaCommand> commands, Instant retainUntil) {
        boolean waiting = saga.status() == SagaStatus.WAITING_PAYMENT && !saga.expiryQueued();
        boolean terminal = saga.status() == SagaStatus.CANCELED || saga.status() == SagaStatus.COMPLETED;
        var state = new SagaRepository.State(saga.id(), saga.status().name(), saga.version(), snapshots.write(saga),
                waiting ? saga.paymentDeadline() : null, terminal ? retainUntil : null);
        var messages = commands.stream().map(command -> new SagaRepository.PendingMessage(command.messageId(),
                command.sagaId(), command.type().name(), command.timestamp(), envelopes.write(command))).toList();
        var timerExpiresAt = commands.stream().anyMatch(command -> command.type() == Type.CreatePayment)
                ? saga.paymentDeadline() : null;
        return repository.commit(state, expectedVersion, inbound, messages, retainUntil, timerExpiresAt);
    }

    @Override
    public List<UUID> duePayments(Instant now, int limit) {
        return repository.duePayments(now, limit);
    }

    @Override
    public List<String> dueOutbox(Instant now, int limit) {
        return repository.dueOutbox(now, limit);
    }

    @Override
    public Optional<LeasedMessage> lease(String key, Instant now) {
        return repository.lease(key, now).map(message -> new LeasedMessage(message.key(), message.lease(),
                message.sagaId(), message.id(), Type.valueOf(message.type()), message.body()));
    }

    @Override
    public void finish(LeasedMessage message) {
        repository.finish(message.key(), message.lease());
    }
}
