# Transactional Spring Boot API

An independent, AI-assisted educational extension of the Java ledger. It exposes a simulated single-currency transfer API, backs the journal with a relational schema and puts balance updates, receipt creation and paired journal writes into one JDBC database transaction.

## Run locally

Install JDK 21 and Maven, then from the repository root:

```sh
mvn -f spring-api/pom.xml test
mvn -f spring-api/pom.xml spring-boot:run
```

The application binds to localhost by default. Simulated accounts start with alice = 10000 and bob = 2500 paise.

```sh
curl -X POST http://localhost:8080/api/v1/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-1' \
  -d '{"source":"alice","target":"bob","amountMinor":1250}'
curl http://localhost:8080/api/v1/accounts/alice/balance
```

Repeat the POST exactly to receive the same receipt. Reuse the key with a changed payload to receive HTTP 409. Invalid input returns 400, unknown accounts 404 and insufficient funds or integer overflow 409.

## Design decisions

- Integer minor units avoid floating-point rounding.
- A primary key enforces unique idempotency keys. A database row lock serializes transfer writes; validation and replay checks happen under that lock.
- The transaction rolls back on runtime exceptions, so account, receipt and journal writes commit together.
- Foreign keys and check constraints protect elementary invariants. The paired journal is balanced by service logic.
- [Integration tests](src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) cover HTTP responses, retries, overflow, concurrency and rollback using H2.

## What if the last write fails?

The [transfer service](src/main/java/dev/portfolio/ledger/api/TransferService.java) updates both balances, saves the receipt and writes the debit before inserting the credit. The rollback test temporarily adds an H2 check constraint that rejects the final credit of 375 paise. It checks both opening balances, an empty receipt table and an empty journal before removing the constraint.

The test then sends the same request twice with the original key. Alice ends with 9,625 paise and Bob with 2,875. The journal contains one debit and one credit. Run just this case from the repository root with:

```sh
mvn -f spring-api/pom.xml -Dtest=LedgerIntegrationTest#rejectedCreditRollsBackBothBalancesReceiptAndDebit test
```

## Scope and trade-offs

H2 is an in-memory development database; state disappears on process shutdown. This is a separate example implementation, not a wrapper around the dependency-free domain model. Global serialization favors clarity over throughput. The example does not implement authentication, authorization, real payments, reconciliation, durable storage, database migrations, multi-currency, operational controls or production security. Do not expose this API publicly or use it with real money. A follow-up could test PostgreSQL via Testcontainers, use ordered account locks and validate rollback on injected database failures.
