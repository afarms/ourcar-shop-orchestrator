package com.ourcar.orchestrator.saga.infrastructure.configuration;

import com.ourcar.orchestrator.saga.core.event.SagaCommand.Destination;

import java.util.Map;

public record QueueUrls(Map<Destination, String> urls) {
    public QueueUrls {
        urls = Map.copyOf(urls);
    }

    public String forDestination(Destination destination) {
        return urls.get(destination);
    }
}
