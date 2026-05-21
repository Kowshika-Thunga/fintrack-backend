package com.fintrack;

import com.fintrack.dto.TransactionEvent;
import com.fintrack.model.Transaction;
import com.fintrack.repository.TransactionRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class TransactionIntegrationTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
        .withDatabaseName("fintrack")
        .withUsername("fintrack")
        .withPassword("fintrack");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @DynamicPropertySource
    static void overrideProps(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", mysql::getJdbcUrl);
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired TestRestTemplate rest;
    @Autowired TransactionRepository transactionRepository;

    @Test
    void submitTransaction_shouldPersistAfterKafkaProcessing() {
        String txId = UUID.randomUUID().toString();
        TransactionEvent event = TransactionEvent.builder()
            .transactionId(txId)
            .accountId("ACC-001")
            .type("CREDIT")
            .amount(new BigDecimal("500.00"))
            .currency("EUR")
            .description("Salary")
            .build();

        ResponseEntity<TransactionEvent> response = rest.postForEntity("/api/v1/transactions", event, TransactionEvent.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        // Wait for Kafka consumer to process and persist
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(transactionRepository.existsByTransactionId(txId)).isTrue();
        });

        Transaction saved = transactionRepository.findByTransactionId(txId).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(Transaction.TransactionStatus.PROCESSED);
        assertThat(saved.getAmount()).isEqualByComparingTo(new BigDecimal("500.00"));
    }

    @Test
    void submitDuplicateTransaction_shouldBeIdempotent() {
        String txId = UUID.randomUUID().toString();
        TransactionEvent event = TransactionEvent.builder()
            .transactionId(txId)
            .accountId("ACC-002")
            .type("DEBIT")
            .amount(new BigDecimal("100.00"))
            .currency("EUR")
            .build();

        rest.postForEntity("/api/v1/transactions", event, TransactionEvent.class);
        rest.postForEntity("/api/v1/transactions", event, TransactionEvent.class); // duplicate

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            assertThat(transactionRepository.existsByTransactionId(txId)).isTrue()
        );

        long count = transactionRepository.findAll().stream()
            .filter(t -> t.getTransactionId().equals(txId)).count();
        assertThat(count).isEqualTo(1); // idempotent — only stored once
    }
}
