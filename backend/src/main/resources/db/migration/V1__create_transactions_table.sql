-- V1__create_transactions_table.sql
CREATE TABLE IF NOT EXISTS transactions (
    id             BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id VARCHAR(36)    NOT NULL UNIQUE,  -- idempotency key
    account_id     VARCHAR(64)    NOT NULL,
    type           VARCHAR(10)    NOT NULL,          -- CREDIT | DEBIT
    amount         DECIMAL(18,2)  NOT NULL,
    currency       VARCHAR(3)     NOT NULL DEFAULT 'EUR',
    description    VARCHAR(255),
    status         VARCHAR(20)    NOT NULL DEFAULT 'PENDING',
    created_at     TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at   TIMESTAMP,
    INDEX idx_account_id  (account_id),
    INDEX idx_created_at  (created_at),
    INDEX idx_status      (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
