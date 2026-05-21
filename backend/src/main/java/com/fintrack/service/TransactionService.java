package com.fintrack.service;

import com.fintrack.dto.TransactionEvent;
import com.fintrack.kafka.TransactionProducer;
import com.fintrack.model.Transaction;
import com.fintrack.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.*;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final TransactionProducer transactionProducer;

    public TransactionEvent submitTransaction(TransactionEvent event) {
        // Assign idempotency key if not provided
        if (event.getTransactionId() == null) {
            event.setTransactionId(UUID.randomUUID().toString());
        }
        transactionProducer.publish(event);
        log.info("Submitted txId={}", event.getTransactionId());
        return event;
    }

    public List<Transaction> getAccountTransactions(String accountId) {
        return transactionRepository.findByAccountIdOrderByCreatedAtDesc(accountId);
    }

    public List<Transaction> getAccountTransactions(String accountId, Instant from, Instant to) {
        return transactionRepository.findByAccountIdAndDateRange(accountId, from, to);
    }

    public Map<String, Object> getAnalyticsSummary() {
        List<Object[]> balances = transactionRepository.findBalancePerAccount();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Object[] row : balances) {
            rows.add(Map.of("accountId", row[0], "balance", row[1]));
        }
        return Map.of(
            "totalAccounts", rows.size(),
            "balances", rows,
            "generatedAt", Instant.now()
        );
    }
}
