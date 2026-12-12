package com.ourcar.orchestrator.saga.infrastructure.configuration;

import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import com.ourcar.orchestrator.saga.core.usecase.OrchestrateSaga;
import com.ourcar.orchestrator.saga.core.usecase.inputport.SagaOperations;
import com.ourcar.orchestrator.saga.interfaceadapter.controller.SagaController;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;
import java.time.Duration;

@Configuration
class SagaConfiguration {
    @Bean
    Clock sagaClock() {
        return Clock.systemUTC();
    }

    @Bean
    SagaOperations sagaOperations(SagaStore store, Clock clock,
                                  @Value("${orchestrator.payment-timeout}") Duration timeout,
                                  @Value("${orchestrator.retention}") Duration retention) {
        return new OrchestrateSaga(store, clock, timeout, retention);
    }

    @Bean
    SagaController sagaController(SagaOperations operations) {
        return new SagaController(operations);
    }
}
