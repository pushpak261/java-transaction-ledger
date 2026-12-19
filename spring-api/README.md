# PayStream API

An independent, AI-assisted educational extension of the Java ledger. It exposes a simulated single-currency transfer API, backs the journal with a relational schema and puts balance updates, receipt creation and paired journal writes and an outbox record into one JDBC database transaction.

## Who can access the API?

| Bearer identity | Balance and activity | Create transfer |
| --- | --- | --- |
| Alice or Bob | Own account only | Own account as source |
| Auditor | Both accounts | Forbidden |
| Missing or invalid token | 401 | 401 |

[Spring Security](src/main/java/dev/portfolio/ledger/api/ApiSecurity.java) checks the route and role. Controller method checks compare the account ID with the authenticated identity before the transfer service sees the request. A customer cannot debit another account by changing the JSON body. The [HTTP tests](src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) check for 403 and verify balances, journal, receipts and outbox records after denial.

### Create local demo credentials

Run these commands once in a shell before starting either mode. Keep the same environment for the API and curl commands. For example, run the Maven process in the background or run curl from a second shell that inherits these variables.

```sh
export PAYSTREAM_ALICE_TOKEN="$(openssl rand -hex 32)"
export PAYSTREAM_BOB_TOKEN="$(openssl rand -hex 32)"
export PAYSTREAM_AUDITOR_TOKEN="$(openssl rand -hex 32)"
```

Each token must be distinct. An unset token disables that identity. No tokens are needed to run tests. These are local opaque bearer tokens with no automatic expiry. Replace them and restart to rotate them. Never commit them or use them outside this loopback demo.

## Run locally

Install JDK 21 and Maven, then from the repository root:

```sh
mvn -f spring-api/pom.xml test
mvn -f spring-api/pom.xml spring-boot:run
```

The application binds to localhost by default. Simulated accounts start with alice = 10000 and bob = 2500 paise.

```sh
curl -H "Authorization: Bearer $PAYSTREAM_ALICE_TOKEN" -X POST http://localhost:8080/api/v1/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-1' \
  -d '{"source":"alice","target":"bob","amountMinor":1250}'
curl -H "Authorization: Bearer $PAYSTREAM_ALICE_TOKEN" http://localhost:8080/api/v1/accounts/alice/balance
```

Try reading Alice's balance with Bob's token (403) and the auditor token (200):

```sh
curl -i -H "Authorization: Bearer $PAYSTREAM_BOB_TOKEN" http://localhost:8080/api/v1/accounts/alice/balance
curl -i -H "Authorization: Bearer $PAYSTREAM_AUDITOR_TOKEN" http://localhost:8080/api/v1/accounts/alice/balance
```

Repeat the POST exactly to receive the same receipt. Reuse the key with a changed payload to receive HTTP 409. Invalid input returns 400, unknown accounts 404 and insufficient funds or integer overflow 409.

## PostgreSQL and Kafka

From `spring-api/`, with Java 21, Maven and Docker Compose installed, run:

```sh
export LEDGER_DB_PASSWORD="$(openssl rand -hex 24)"
docker compose up -d --wait
mvn spring-boot:run -Dspring-boot.run.profiles=postgres,kafka
```

Keep the same password when reusing the database volume. Flyway runs the versioned SQL migrations when the API starts. The Compose ports bind to localhost. Run `docker compose stop` from the same shell to stop the containers after stopping the API.

Repeat the transfer above twice with the same key, then query:

```sh
curl -H "Authorization: Bearer $PAYSTREAM_ALICE_TOKEN" http://localhost:8080/api/v1/accounts/alice/activity
```

On a fresh database the eventual result is `{"transferCount":1,"sentMinor":1250,"receivedMinor":0}`. An immediate read can return zeros. Use the balance endpoint for current funds.

## How an event reaches the activity view

1. The receipt, balance changes, both journal lines and a pending outbox row commit together. A repeated request returns the existing receipt.
2. A worker polls up to 25 due rows per batch. Local mode calls the projection directly. Kafka mode uses the transfer UUID as both key and value on `ledger.transfer-posted.v1`. The subscriber reads the receipt from the same database.
3. The worker marks a row `SENT` after delivery to the local projection or broker acknowledgement. In Kafka mode this says nothing about consumer progress. Delivery can repeat. A receipt lock and primary key prevent duplicate activity.
4. Publisher failures schedule retries at 1, 2, 4 and 8 seconds from batch start. After five failed attempts the row becomes `DEAD`. Repair the cause before requeuing a specific row. Consumer processing retries twice before the record moves to a Kafka dead-letter topic. If dead-letter publication fails, recovery is not acknowledged. See [operations](../docs/operations.md#2-diagnose-delivery-failures) for inspection and replay.

Inspect the backlog and requeue a parked notification in your local SQL client:

```sql
SELECT state, COUNT(*) FROM transfer_outbox GROUP BY state;
SELECT transfer_id, failures FROM transfer_outbox WHERE state = 'DEAD';
UPDATE transfer_outbox SET state = 'PENDING', failures = 0, due_ms = 0
WHERE transfer_id = '<replace-with-transfer-uuid>' AND state = 'DEAD';
```

## Design decisions

- Integer minor units avoid floating-point rounding.
- Each transfer locks its two account rows in ascending Java string order with `SELECT ... FOR UPDATE`. Both directions take the same locks in the same order. Transfers with no shared accounts can proceed independently.
- A receipt lookup before locking handles retries. A second lookup after locking catches a retry that waited for a concurrent commit under READ COMMITTED. If unrelated pairs race on the same key, the unique receipt constraint rejects the loser. HTTP 409 rolls back that transaction.

### Reproducing the concurrency checks

[LedgerIntegrationTest](src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) holds Alice's transfer to Bob open and requires Carol's transfer to Dan to commit before releasing it. Another test runs 40 transfers in opposite directions, then checks both balances and 80 journal rows. A third races unrelated transfers on one key and checks for one success, one conflict and one event.

The [CI workflow](../.github/workflows/spring-api-ci.yml) runs the same integration suite against H2 and a fresh PostgreSQL database, isolated from the Kafka smoke test. These checks establish concurrency behavior without measuring throughput. Upgrading the demo requires stopping the old writer first. An unused legacy mutex table can remain in an existing volume.
- The transaction rolls back on runtime exceptions, so account, receipt and journal writes commit together.
- Foreign keys and check constraints protect elementary invariants. The paired journal is balanced by service logic.
- [Integration tests](src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) cover HTTP responses, retries, overflow, concurrency and rollback using H2.

## What if the last write fails?

The [transfer service](src/main/java/dev/portfolio/ledger/api/TransferService.java) updates both balances, saves the receipt and writes the debit before inserting the credit. The rollback test temporarily adds an H2 check constraint that rejects the final credit of 375 paise. It checks both opening balances, an empty receipt table and an empty journal before removing the constraint.

The test then sends the same request twice with the original key. Alice ends with 9,625 paise and Bob with 2,875. The journal contains one debit and one credit. Run just this case from the repository root with:

```sh
mvn -f spring-api/pom.xml -Dtest=LedgerIntegrationTest#rejectedCreditRollsBackBothBalancesReceiptAndDebit test
```

## Database migration and upgrade

Flyway manages the schema on both H2 and PostgreSQL. [V1](src/main/resources/db/migration/V1__initial_ledger.sql) creates the original tables and demo accounts; [V2](src/main/resources/db/migration/V2__protect_event_state.sql) rejects invalid retry counters, negative scheduling times and invalid activity rows. Flyway validates applied migration checksums on startup. A second startup applies no migrations and leaves existing balances intact. Add new SQL as a new version instead of editing an applied migration.

### Existing PostgreSQL volume from before Flyway

Do not remove the volume or run V1 over existing tables. Stop the API, back up the database and verify that the existing accounts, transfers, journal, outbox, activity tables and constraints match V1 (older versions may have an unused mutex table). If they differ, resolve the difference before continuing. On an empty database no baseline is needed.

Only for a verified V1-equivalent legacy database with no Flyway history, start once with `SPRING_FLYWAY_BASELINE_ON_MIGRATE=true` and `SPRING_FLYWAY_BASELINE_VERSION=1`. Flyway records V1 as the baseline and applies V2. Stop the API and remove the overrides before the next startup. Automatic baselining and Flyway clean are disabled by default so the application cannot silently adopt an unrelated schema.

The [migration tests](src/test/java/dev/portfolio/ledger/api/SchemaMigrationTest.java) verify fresh setup, no reseeding on restart, explicit adoption of a populated legacy schema and preservation of its transfer and journal records. CI runs them on both database engines. These are simulated data tests; an actual existing volume would still need backup and schema verification.

## Operations and deployment

[Monitoring, tracing, failure recovery, load test and deployment walkthrough](../docs/operations.md).

## Scope and trade-offs

The default H2 database resets on shutdown. PostgreSQL uses a named volume. Kafka uses a single local container with disposable storage. Use stop and start to retain the container. Removing it can lose unconsumed messages, and replaying old IDs against a fresh database can create dead-letter records. This example assumes one relay worker and a shared database. It has no broker redundancy, external identity provider or external payment integration. Keep it local and use simulated funds only.
