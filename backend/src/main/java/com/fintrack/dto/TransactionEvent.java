package com.fintrack.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransactionEvent {
    private String transactionId;   // used as Kafka message key → same partition per account
    private String accountId;
    private String type;            // CREDIT | DEBIT
    private BigDecimal amount;
    private String currency;
    private String description;
    @Builder.Default
    private Instant eventTime = Instant.now();
}
