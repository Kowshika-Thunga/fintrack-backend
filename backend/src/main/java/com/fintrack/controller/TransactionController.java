package com.fintrack.controller;

import com.fintrack.dto.TransactionEvent;
import com.fintrack.model.Transaction;
import com.fintrack.service.TransactionService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.time.Instant;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/transactions")
@RequiredArgsConstructor
@CrossOrigin(origins = "${app.cors.allowed-origins}")
public class TransactionController {

    private final TransactionService transactionService;

    /**
     * POST /api/v1/transactions
     * Accepts a transaction and publishes it to Kafka for async processing.
     */
    @PostMapping
    public ResponseEntity<TransactionEvent> submit(@Valid @RequestBody TransactionEvent event) {
        return ResponseEntity.accepted().body(transactionService.submitTransaction(event));
    }

    /**
     * GET /api/v1/transactions/{accountId}
     * Returns all transactions for an account (optionally filtered by date range).
     */
    @GetMapping("/{accountId}")
    public ResponseEntity<List<Transaction>> getByAccount(
            @PathVariable String accountId,
            @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to) {

        List<Transaction> result = (from != null && to != null)
            ? transactionService.getAccountTransactions(accountId, from, to)
            : transactionService.getAccountTransactions(accountId);

        return ResponseEntity.ok(result);
    }

    /**
     * GET /api/v1/transactions/analytics/summary
     * Returns per-account balance summary for the dashboard.
     */
    @GetMapping("/analytics/summary")
    public ResponseEntity<Map<String, Object>> summary() {
        return ResponseEntity.ok(transactionService.getAnalyticsSummary());
    }
}
