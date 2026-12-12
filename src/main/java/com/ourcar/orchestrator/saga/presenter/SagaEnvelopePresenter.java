package com.ourcar.orchestrator.saga.presenter;

import com.ourcar.orchestrator.saga.core.event.SagaCommand;

import java.util.Map;
import java.util.UUID;

public final class SagaEnvelopePresenter {
    public static final String SOURCE = "ourcar-shop-orchestrator";

    public Envelope present(SagaCommand command) {
        return new Envelope(1, command.messageId(), command.sagaId(), command.correlationId(),
                command.type().name(), SOURCE, command.timestamp().toString(), command.version(), command.payload());
    }

    public record Envelope(int schemaVersion, UUID messageId, UUID sagaId, UUID correlationId, String commandType,
                           String source, String timestamp, long sagaVersion, Map<String, Object> payload) {
        @Override
        public String toString() {
            return "Envelope[id=" + messageId + ", type=" + commandType + "]";
        }
    }
}
