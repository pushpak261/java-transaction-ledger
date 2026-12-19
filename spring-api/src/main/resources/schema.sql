CREATE TABLE ledger_mutex (id INT PRIMARY KEY);
INSERT INTO ledger_mutex VALUES (1);
CREATE TABLE accounts (
  account_id VARCHAR(64) PRIMARY KEY,
  balance_minor BIGINT NOT NULL CHECK (balance_minor >= 0)
);
INSERT INTO accounts VALUES ('alice', 10000), ('bob', 2500);
CREATE TABLE transfers (
  request_key VARCHAR(128) PRIMARY KEY,
  transfer_id VARCHAR(36) NOT NULL UNIQUE,
  source_id VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
  target_id VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
  amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
  CHECK (source_id <> target_id)
);
CREATE TABLE journal_entries (
  transfer_id VARCHAR(36) NOT NULL REFERENCES transfers(transfer_id),
  account_id VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
  delta_minor BIGINT NOT NULL CHECK (delta_minor <> 0),
  PRIMARY KEY (transfer_id, account_id)
);

-- One TransferPosted notification per committed receipt.
CREATE TABLE transfer_outbox (
  transfer_id VARCHAR(36) PRIMARY KEY REFERENCES transfers(transfer_id),
  state VARCHAR(12) DEFAULT 'PENDING' NOT NULL CHECK (state IN ('PENDING','SENT','DEAD')),
  failures INT DEFAULT 0 NOT NULL,
  due_ms BIGINT DEFAULT 0 NOT NULL
);
CREATE INDEX outbox_ready ON transfer_outbox(state, due_ms, transfer_id);

-- A separate read model. The primary key doubles as the consumer's deduplication key.
CREATE TABLE transfer_activity (
  transfer_id VARCHAR(36) PRIMARY KEY REFERENCES transfers(transfer_id),
  source_id VARCHAR(64) NOT NULL,
  target_id VARCHAR(64) NOT NULL,
  amount_minor BIGINT NOT NULL
);
CREATE INDEX activity_source ON transfer_activity(source_id);
CREATE INDEX activity_target ON transfer_activity(target_id);
