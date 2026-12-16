package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway;
import com.ourcar.orchestrator.saga.core.usecase.inputport.SagaOperations;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.mockito.Mockito.*;

class PaymentExpirySchedulerTest {
    private final Clock clock = Clock.fixed(Instant.parse("2026-12-16T12:00:00Z"), ZoneOffset.UTC);
    private final SagaWorkGateway work = mock(SagaWorkGateway.class);
    private final SagaOperations operations = mock(SagaOperations.class);
    private final PaymentExpiryScheduler scheduler = new PaymentExpiryScheduler(work, operations, clock);

    @Test
    void continuesWithOtherPaymentsAndRetriesOnlyThePendingSagaOnNextPoll() {
        var pending = UUID.randomUUID();
        var other = UUID.randomUUID();
        when(work.duePayments(clock.instant(), 100)).thenReturn(List.of(pending, other))
                .thenReturn(List.of(pending));
        doThrow(new IllegalStateException()).doNothing().when(operations).scheduleExpiry(pending);

        scheduler.expire();
        verify(operations).scheduleExpiry(other);
        scheduler.expire();

        verify(operations, times(2)).scheduleExpiry(pending);
        verifyNoMoreInteractions(operations);
    }

    @Test
    void failedDeadlineQueryDoesNotScheduleAnExpiryOrPreventTheNextPoll() {
        var due = UUID.randomUUID();
        when(work.duePayments(clock.instant(), 100)).thenThrow(new IllegalStateException())
                .thenReturn(List.of(due));

        scheduler.expire();
        verifyNoInteractions(operations);
        scheduler.expire();
        verify(operations).scheduleExpiry(due);
    }
}
