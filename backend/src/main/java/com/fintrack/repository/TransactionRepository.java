package com.fintrack.repository;

import com.fintrack.model.Transaction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public interface TransactionRepository extends JpaRepository<Transaction, Long> {

    Optional<Transaction> findByTransactionId(String transactionId);

    boolean existsByTransactionId(String transactionId); // idempotency check

    List<Transaction> findByAccountIdOrderByCreatedAtDesc(String accountId);

    @Query("""
        SELECT t FROM Transaction t
        WHERE t.accountId = :accountId
          AND t.createdAt BETWEEN :from AND :to
        ORDER BY t.createdAt DESC
    """)
    List<Transaction> findByAccountIdAndDateRange(String accountId, Instant from, Instant to);

    @Query("""
        SELECT t.accountId, SUM(CASE WHEN t.type = 'CREDIT' THEN t.amount ELSE -t.amount END)
        FROM Transaction t
        WHERE t.status = 'PROCESSED'
        GROUP BY t.accountId
    """)
    List<Object[]> findBalancePerAccount();
}
