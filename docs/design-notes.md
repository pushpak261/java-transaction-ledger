# Engineering design notes

## Use case

The goal is to demonstrate transfer-domain correctness without external services or real financial data. The implementation chooses a small scope so that anyone can reproduce its tests with Java 21.

## Why a single lock?

One lock provides a straightforward linearization point for transfers, opening accounts and snapshots. A successful transfer is committed as one operation with two entries and a stored receipt. Before the commit, account existence, available funds and overflow are checked.

This deliberately sacrifices throughput and is limited to one process. It is not a database transaction, and it does not promise recovery from process termination or resource exhaustion.

## Idempotency and failure

A completed transfer is indexed by the supplied key and the complete request. An identical replay returns the same receipt; reusing a key for different fields is a conflict. A rejected request is not recorded. In a durable service, the key scope, request fingerprint, unique constraint, retention policy and response replay behavior should be explicitly defined.

## Persistence evolution (proposed, not implemented)

1. Store account balances in a database with one row per account and immutable transaction/journal records.
2. Establish a unique constraint on idempotency keys within an appropriate caller scope.
3. Lock account rows in consistent order, validate the balance and update both entries inside one database transaction.
4. Use transaction isolation and tests to verify concurrency, rollback and unknown-outcome retry behavior.
5. Add authorization, audit retention, request validation and monitoring before exposing an API.
6. Evaluate event publication via a transactional outbox if a downstream service needs transfer events.

Never treat the in-memory map or a distributed cache as the authoritative record for a durable ledger.

## Suggested interview walkthrough

- Explain why integer minor units are used and why the credit overflow check occurs before mutation.
- Show what happens if two callers use the same idempotency key concurrently.
- Describe how the current implementation avoids an overspend race.
- Identify the limitations of an in-process lock.
- Propose database-level constraints and crash recovery, and explain how you would test them.

## Follow-up practice

Extend this code yourself with a persistent repository contract, a separate integration test suite and a load test with synthetic data. Compare the results and document the measured environment rather than assuming production-scale performance.
