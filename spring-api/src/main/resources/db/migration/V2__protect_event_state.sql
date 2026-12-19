-- Protect the retry scheduler and activity projection against corrupt writes.
ALTER TABLE transfer_outbox ADD CONSTRAINT outbox_nonnegative_failures CHECK (failures >= 0);
ALTER TABLE transfer_outbox ADD CONSTRAINT outbox_nonnegative_due CHECK (due_ms >= 0);
ALTER TABLE transfer_activity ADD CONSTRAINT activity_positive_amount CHECK (amount_minor > 0);
ALTER TABLE transfer_activity ADD CONSTRAINT activity_distinct_accounts CHECK (source_id <> target_id);
