package com.fintrack.kafka;

import com.fintrack.config.KafkaConfig;
import com.fintrack.dto.TransactionEvent;
import com.fintrack.model.Transaction;
import com.fintrack.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import java.time.Instant;

@Component
@Slf4j
@RequiredArgsConstructor
public class TransactionConsumer {

    private final TransactionRepository transactionRepository;

    @KafkaListener(
        topics = KafkaConfig.TRANSACTIONS_TOPIC,
        groupId = "fintrack-processor",
        concurrency = "3"           // 3 threads, one per partition group
    )
    @Transactional
    public void consume(TransactionEvent event, Acknowledgment ack,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Consuming txId={} partition={} offset={}", event.getTransactionId(), partition, offset);

        // ── Idempotency guard ─────────────────────────────────────────────────
        if (transactionRepository.existsByTransactionId(event.getTransactionId())) {
            log.warn("Duplicate event skipped: txId={}", event.getTransactionId());
            ack.acknowledge();
            return;
        }

        try {
            Transaction tx = Transaction.builder()
                .transactionId(event.getTransactionId())
                .accountId(event.getAccountId())
                .type(event.getType())
                .amount(event.getAmount())
                .currency(event.getCurrency())
                .description(event.getDescription())
                .status(Transaction.TransactionStatus.PROCESSED)
                .processedAt(Instant.now())
                .build();

            transactionRepository.save(tx);
            log.info("Persisted txId={} status=PROCESSED", event.getTransactionId());
            ack.acknowledge();  // manual ack only on success

        } catch (Exception e) {
            log.error("Processing failed for txId={}: {}", event.getTransactionId(), e.getMessage());
            throw e; // let error handler retry → DLT after exhaustion
        }
    }

    @KafkaListener(topics = KafkaConfig.TRANSACTIONS_DLT, groupId = "fintrack-dlt-monitor")
    public void consumeDlt(TransactionEvent event) {
        log.error("DLT received — manual review required: txId={} accountId={}",
                  event.getTransactionId(), event.getAccountId());
        // In production: alert PagerDuty / CloudWatch alarm
    }
}
