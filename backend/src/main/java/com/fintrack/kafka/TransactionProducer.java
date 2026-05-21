package com.fintrack.kafka;

import com.fintrack.config.KafkaConfig;
import com.fintrack.dto.TransactionEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionProducer {

    private final KafkaTemplate<String, TransactionEvent> kafkaTemplate;

    /**
     * Publishes a transaction event keyed by accountId so all events for the
     * same account land in the same partition — preserving order per account.
     */
    public CompletableFuture<SendResult<String, TransactionEvent>> publish(TransactionEvent event) {
        log.info("Publishing transaction event: txId={} accountId={} amount={}",
                 event.getTransactionId(), event.getAccountId(), event.getAmount());

        CompletableFuture<SendResult<String, TransactionEvent>> future =
            kafkaTemplate.send(KafkaConfig.TRANSACTIONS_TOPIC, event.getAccountId(), event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.debug("Published to partition={} offset={}",
                         result.getRecordMetadata().partition(),
                         result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish txId={}: {}", event.getTransactionId(), ex.getMessage());
            }
        });
        return future;
    }
}
