package com.ourcar.orchestrator.saga.infrastructure.configuration;

import com.ourcar.orchestrator.saga.core.event.SagaCommand.Destination;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Duration;
import java.util.Map;

@Configuration
@Profile("prod")
@EnableScheduling
class SagaAwsConfiguration {
    @Bean
    DynamoDbClient sagaDynamo(@Value("${orchestrator.aws.region}") String region) {
        return DynamoDbClient.builder().region(Region.of(region)).overrideConfiguration(config ->
                config.apiCallTimeout(Duration.ofSeconds(12)).apiCallAttemptTimeout(Duration.ofSeconds(5))).build();
    }

    @Bean
    SqsClient sagaSqs(@Value("${orchestrator.aws.region}") String region) {
        return SqsClient.builder().region(Region.of(region)).overrideConfiguration(config ->
                config.apiCallTimeout(Duration.ofSeconds(25)).apiCallAttemptTimeout(Duration.ofSeconds(15))).build();
    }

    @Bean
    QueueUrls sagaQueueUrls(@Value("${orchestrator.aws.orchestrator-queue}") String orchestrator,
                           @Value("${orchestrator.aws.inventory-queue}") String inventory,
                           @Value("${orchestrator.aws.sales-queue}") String sales,
                           @Value("${orchestrator.aws.payment-queue}") String payment,
                           @Value("${orchestrator.aws.notification-queue}") String notification) {
        return new QueueUrls(Map.of(Destination.ORCHESTRATOR, orchestrator, Destination.INVENTORY, inventory,
                Destination.SALES, sales, Destination.PAYMENT, payment, Destination.NOTIFICATION, notification));
    }
}
