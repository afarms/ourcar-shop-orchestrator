package com.ourcar.orchestrator;

import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("local")
class LocalProfileTest {
    @Autowired MockMvc mvc;
    @Autowired ApplicationContext context;

    @Test
    void exposesLivenessAndReadinessWithoutAwsClients() throws Exception {
        //arrange
        var liveness = get("/actuator/health/liveness");
        var readiness = get("/actuator/health/readiness");

        //act
        var live = mvc.perform(liveness);
        var ready = mvc.perform(readiness);

        //assert
        live.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("UP"));
        ready.andExpect(status().isOk()).andExpect(jsonPath("$.status").value("UP"));
        assertThat(context.getBeansOfType(SagaStore.class)).hasSize(1);
        assertThat(context.getBeansOfType(DynamoDbClient.class)).isEmpty();
        assertThat(context.getBeansOfType(SqsClient.class)).isEmpty();
    }
}
