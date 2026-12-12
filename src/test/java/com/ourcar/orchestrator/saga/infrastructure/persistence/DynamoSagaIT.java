package com.ourcar.orchestrator.saga.infrastructure.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ourcar.orchestrator.saga.core.entity.Saga;
import com.ourcar.orchestrator.saga.core.enums.SagaStatus;
import com.ourcar.orchestrator.saga.core.event.SagaCommand.Type;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import com.ourcar.orchestrator.saga.core.event.SagaEvent.*;
import com.ourcar.orchestrator.saga.core.usecase.OrchestrateSaga;
import com.ourcar.orchestrator.saga.infrastructure.messaging.SagaEnvelopeCodec;
import com.ourcar.orchestrator.saga.infrastructure.persistence.adapter.SagaPersistenceAdapter;
import com.ourcar.orchestrator.saga.infrastructure.persistence.mapper.SagaSnapshotCodec;
import com.ourcar.orchestrator.saga.infrastructure.persistence.repository.DynamoSagaRepository;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.net.URI;
import java.time.*;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class DynamoSagaIT {
    @Container
    static final GenericContainer<?> DYNAMO = new GenericContainer<>("amazon/dynamodb-local:2.6.1")
            .withExposedPorts(8000).withCommand("-jar", "DynamoDBLocal.jar", "-inMemory", "-sharedDb");

    private static final String TABLE = "ourcar-shop-saga-state";
    private static final Instant NOW = Instant.parse("2035-12-09T15:00:00Z");
    private static final Duration TIMEOUT = Duration.ofMinutes(30);
    private static final Duration RETENTION = Duration.ofDays(30);
    private static DynamoDbClient dynamo;
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    private final SagaEnvelopeCodec codec = new SagaEnvelopeCodec(json);

    @BeforeAll
    static void createTable() {
        //arrange
        dynamo = DynamoDbClient.builder().region(Region.US_EAST_1)
                .endpointOverride(URI.create("http://" + DYNAMO.getHost() + ":" + DYNAMO.getMappedPort(8000)))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"))).build();
        dynamo.createTable(request -> request.tableName(TABLE).billingMode(BillingMode.PAY_PER_REQUEST)
                .attributeDefinitions(attribute("sagaId"), attribute("status"), attribute("paymentDeadline"))
                .keySchema(key("sagaId", KeyType.HASH))
                .globalSecondaryIndexes(GlobalSecondaryIndex.builder().indexName("status-paymentDeadline-index")
                        .keySchema(key("status", KeyType.HASH), key("paymentDeadline", KeyType.RANGE))
                        .projection(projection -> projection.projectionType(ProjectionType.KEYS_ONLY)).build()));
        dynamo.updateTimeToLive(request -> request.tableName(TABLE)
                .timeToLiveSpecification(ttl -> ttl.enabled(true).attributeName("expiresAt")));
    }

    @AfterAll
    static void closeClient() {
        if (dynamo != null) {
            dynamo.close();
        }
    }

    @Test
    void atomicallyRejectsStaleRevisionAndDuplicateMessageThenRetriesCommittedOutbox() throws Exception {
        //arrange
        var store = store();
        var useCase = operations(store, NOW);
        var creation = creation();
        var stale = Saga.start(creation);
        var staleOutbox = stale.apply(creation, NOW, TIMEOUT);
        var barrier = new CyclicBarrier(2);

        //act
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> { barrier.await(5, TimeUnit.SECONDS); useCase.handle(creation); return null; });
            var second = executor.submit(() -> { barrier.await(5, TimeUnit.SECONDS); useCase.handle(creation); return null; });
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
        }
        var refused = store.commit(stale, 0, UUID.randomUUID(), staleOutbox, NOW.plus(RETENTION));
        var key = "OUTBOX#" + staleOutbox.getFirst().messageId();
        var leased = store.lease(key, NOW).orElseThrow();
        var blockedLease = store.lease(key, NOW.plusSeconds(1));
        var retry = store.lease(key, NOW.plusSeconds(60)).orElseThrow();
        store.finish(leased);
        store.finish(retry);

        //assert
        assertThat(refused).isFalse();
        assertThat(store.processed(creation.messageId())).isTrue();
        assertThat(store.find(creation.sagaId()).orElseThrow().version()).isEqualTo(1);
        assertThat(blockedLease).isEmpty();
        assertThat(retry.id()).isEqualTo(leased.id());
        assertThat(retry.body()).isEqualTo(leased.body());
        assertThat(store.lease(key, NOW.plusSeconds(120))).isEmpty();
    }

    @Test
    void queriesActiveDeadlineAndCommitsTimerAndStableExpiryOutbox() throws Exception {
        //arrange
        var creation = creation();
        var store = store();
        var useCase = operations(store, NOW);
        var start = Saga.start(creation);
        var reserve = start.apply(creation, NOW, TIMEOUT).getFirst();
        var unit = ((Created) creation.payload()).unitId();
        useCase.handle(creation);
        useCase.handle(new SagaEvent(UUID.randomUUID(), creation.sagaId(), creation.correlationId(), creation.orderId(),
                reserve.version(), new Reserved(unit, new java.math.BigDecimal("125.00"))));
        var deadline = NOW.plus(TIMEOUT);
        var scheduler = operations(store, deadline);

        //act
        var early = store.duePayments(deadline.minusNanos(1), 100);
        var due = store.duePayments(deadline, 100);
        var timer = item("EXPIRY#" + creation.sagaId());
        scheduler.scheduleExpiry(creation.sagaId());
        var afterFirst = store.find(creation.sagaId()).orElseThrow();
        scheduler.scheduleExpiry(creation.sagaId());
        var outbox = store.dueOutbox(deadline, 100).stream()
                .map(DynamoSagaIT::item)
                .filter(entry -> Type.PaymentFailed.name().equals(entry.get("type").s()))
                .filter(entry -> creation.sagaId().toString().equals(entry.get("owner").s())).toList();
        var expired = codec.read(outbox.getFirst().get("body").s());
        scheduler.handle(expired);
        scheduler.handle(expired);

        //assert
        assertThat(early).doesNotContain(creation.sagaId());
        assertThat(due).contains(creation.sagaId());
        assertThat(timer.get("expiresAt").n()).isEqualTo(Long.toString(deadline.getEpochSecond()));
        assertThat(afterFirst.expiryQueued()).isTrue();
        assertThat(outbox).hasSize(1);
        assertThat(store.processed(expired.messageId())).isTrue();
        assertThat(store.find(creation.sagaId()).orElseThrow().status()).isEqualTo(SagaStatus.CANCELING);
        assertThat(item(creation.sagaId().toString())).doesNotContainKey("expiresAt");
    }

    private SagaEvent creation() {
        return new SagaEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), null,
                new Created(UUID.randomUUID(), UUID.randomUUID(), "buyer@example.com"));
    }

    private SagaPersistenceAdapter store() {
        return new SagaPersistenceAdapter(new DynamoSagaRepository(dynamo, TABLE), new SagaSnapshotCodec(json), codec);
    }

    private OrchestrateSaga operations(SagaPersistenceAdapter store, Instant now) {
        return new OrchestrateSaga(store, Clock.fixed(now, ZoneOffset.UTC), TIMEOUT, RETENTION);
    }

    private static Map<String, AttributeValue> item(String id) {
        return dynamo.getItem(request -> request.tableName(TABLE).consistentRead(true)
                .key(Map.of("sagaId", AttributeValue.fromS(id)))).item();
    }

    private static AttributeDefinition attribute(String name) {
        return AttributeDefinition.builder().attributeName(name).attributeType(ScalarAttributeType.S).build();
    }

    private static KeySchemaElement key(String name, KeyType type) {
        return KeySchemaElement.builder().attributeName(name).keyType(type).build();
    }
}
