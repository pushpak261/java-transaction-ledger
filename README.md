# PayStream

[Try the interactive browser demo](https://pushpak261.github.io/pushpak261/#paystream) — a simplified client-side simulation with fictional data; the real backend runs locally.

**Event-driven payment simulator built with Java 21, Spring Boot, PostgreSQL and Apache Kafka**

PayStream handles retries in two places. If a client resends a transfer after a timeout, the API returns the original receipt. If Kafka delivers the same event twice, the consumer records a single activity entry.

The [end-to-end test](https://github.com/pushpak261/paystream/actions/runs/50427158486) submits a ₹12.50 transfer twice against PostgreSQL and Kafka and checks for one transfer totaling ₹12.50. [Run it locally](spring-api/README.md#postgresql-and-kafka) with Docker Compose.

The API writes balances, journal entries, the receipt and a pending event in one database transaction. A background worker publishes the event after commit. During a broker outage, the balance stays current while the activity report can lag.

[Create demo tokens](spring-api/README.md#create-local-demo-credentials) · [Run the API](spring-api/README.md) · [Outbox relay](spring-api/src/main/java/dev/portfolio/ledger/api/EventRelay.java) · [Consumer](spring-api/src/main/java/dev/portfolio/ledger/api/ActivityProjection.java) · [Integration tests](spring-api/src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) · [CI results](https://github.com/pushpak261/paystream/actions/workflows/spring-api-ci.yml)

```mermaid
flowchart LR
    A[POST transfer] --> B[Spring transaction]
    B --> C[(Balances, receipt, journal and outbox)]
    C --> D[Relay]
    D --> E[Kafka]
    D -->|Local mode| F[Activity projection]
    E --> F
    F --> G[GET account activity]
```

## Who can move funds?

The Spring API requires a bearer token. Customers can read and debit only their own account. The auditor can inspect both accounts but cannot submit transfers. [Access rules and curl examples](spring-api/README.md#who-can-access-the-api) include a denied request you can reproduce locally.

## What if delivery succeeds but the acknowledgement is lost?

The relay may publish a transfer ID again. The consumer locks that receipt and inserts at most one activity row per transfer. Replaying a notification never invokes the transfer service. The [broker test](spring-api/src/test/java/dev/portfolio/ledger/api/KafkaDeliveryTest.java) exercises scheduled delivery through Kafka. The [failure tests](spring-api/src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) cover a missing acknowledgement, an unavailable broker and rollback when the outbox insert fails.

Use `mvn -f spring-api/pom.xml test` for the Spring suite. The [Compose walkthrough](spring-api/README.md#postgresql-and-kafka) runs the API against local containers.

## Can two transfers run at once?

The Spring API locks only the two participating accounts in a consistent order. The [concurrency test](spring-api/src/test/java/dev/portfolio/ledger/api/LedgerIntegrationTest.java) keeps one payment transaction open and verifies that an unrelated pair can finish before the first commits. [Read about the locking and retry rules](spring-api/README.md#reproducing-the-concurrency-checks).

## Evolving the database safely

[Versioned Flyway migrations](spring-api/src/main/resources/db/migration/) manage the schema on startup. Tests cover fresh creation, restarting without overwriting balances, and adopting the prior schema without losing recorded transfers. [Migration and upgrade instructions](spring-api/README.md#database-migration-and-upgrade).

## Operational engineering

- [Kafka failure recovery](docs/operations.md#2-diagnose-delivery-failures) — bounded retries, dead-letter inspection and idempotent replay.
- [Monitoring and tracing](docs/operations.md#3-observe-the-system-linux-docker-host) — Prometheus, Grafana and OpenTelemetry with Jaeger.
- [k6 retry benchmark](docs/operations.md#4-reproduce-measured-performance) — repeatable workload and CI result artifact.
- [Kubernetes and AWS](docs/operations.md#5-container-and-kubernetes) — local cluster deployment and optional Terraform infrastructure configuration.

These are local engineering demonstrations. AWS infrastructure is not deployed.

## Reproducible benchmark

On 19 December 2026, [the PostgreSQL/Kafka CI run](https://github.com/pushpak261/paystream/actions/runs/50451976115) ran the k6 retry scenario with four virtual users, one setup payment, and 200 identical retry requests.

| Metric | Observed |
| --- | ---: |
| Retry receipt checks | 200/200 |
| HTTP failures | 0/201 |
| Median HTTP latency | 9.76 ms |
| p95 HTTP latency | 17.61 ms |
| Requests per second (short run) | 369.38 |

The [benchmark artifact](https://github.com/pushpak261/paystream/actions/runs/50451976115/artifacts/17294613968) contains the k6 summary. Measurements reflect a short, local CI replay workload, not sustained throughput for independent payment writes. Machine, network and database conditions affect results.

[Run the benchmark](docs/operations.md#4-reproduce-measured-performance).

## Standalone Java model

Alice sends Bob ₹12.50. The transfer goes through, but the response never reaches her client. What should happen when it retries?

In this Java 21 simulation, the same request and idempotency key return the original receipt. Changing the amount while reusing the key raises a conflict. The demo below lets you check the balances and journal after both calls.

[Java 21 checks](https://github.com/pushpak261/paystream/actions/workflows/ci.yml) · [Spring Boot API](spring-api/README.md) · [Journal replay](src/main/java/dev/portfolio/ledger/JournalAudit.java) · [Tests](src/test/java/dev/portfolio/ledger/LedgerTest.java)

## Can the journal explain every balance?

A zero net delta can hide a duplicated transfer or a credit posted to the wrong account. `JournalAudit.verify` replays each debit and credit from trusted opening balances, checks unique transfer IDs, currency, timestamps and available funds, then compares every account with the immutable snapshot. Replay runs outside the transfer lock in expected O(accounts + entries) time and O(accounts + transfers) space.

The seeded test posts 1,000 transfers and retries each one. It expects exactly 2,000 entries. Separate fixtures introduce balance drift, a missing credit, a repeated transfer and an unbalanced pair. Replay checks internal consistency only. Coordinated changes to both the journal and balances can escape detection.

## Run the standalone model

Requires a Java 21 JDK and Bash (Git Bash or WSL on Windows). No database, Maven, external dependencies or credentials are needed.

```bash
bash scripts/test.sh
bash scripts/demo.sh
```

The demo starts with simulated account balances in INR minor units (paise), posts a transfer and retries the same request.

```text
Same receipt on retry: true
Balances (paise): {alice=8750, bob=3250}
Journal entries: 2
Net journal delta: 0
```

Map iteration order may differ. Amounts are integers in minor units, not floating-point values.

## Standalone model design

```mermaid
flowchart LR
  A[Transfer request] --> B{Idempotency key seen?}
  B -->|Matching request| C[Return original receipt]
  B -->|Changed request| D[Reject conflict]
  B -->|New request| E[Validate accounts and amount]
  E --> F[Check funds and arithmetic]
  F --> G[Commit under one lock]
  G --> H[Debit and credit entries]
  G --> I[Updated balances]
  G --> J[Receipt indexed by key]
```

| Invariant | Implementation |
| --- | --- |
| Conservation of value | Each accepted transfer adds equal and opposite journal entries. |
| No overspending | Positive amounts and available balance are validated under the same lock. |
| Idempotency | Repeated identical keys return the first receipt; conflicting payloads are rejected. |
| Atomicity | Account checks and exact arithmetic happen before state is mutated. One process-local lock serializes valid transfers. |
| Consistent reads | Immutable snapshots copy balances and journal entries while the lock is held. |
| Currency | The ledger is initialized for one currency. All values use signed integer minor units. |

## Validation and tests

Run the domain suite with `bash scripts/test.sh` or review the linked CI runs.

| Test area | Cases covered |
| --- | --- |
| Correctness | Balanced journal, exact balances, deterministic timestamps |
| Resilience | Invalid input, missing accounts, insufficient funds, arithmetic overflow |
| Replay handling | Identical request replay, changed-key payload conflict, retry after insufficient funds |
| Concurrency | 64 requests with one idempotency key, 100 concurrent distinct withdrawal transfers against limited simulated funds |
| State | Duplicate accounts and immutable independent snapshots |

## Project structure

- `src/main/java/dev/portfolio/ledger/Ledger.java` — domain model and transaction service.
- `src/main/java/dev/portfolio/ledger/Demo.java` — example demonstrating retry behavior.
- `src/test/java/dev/portfolio/ledger/LedgerTest.java` — executable correctness and concurrency checks.
- `scripts/` — build-free run scripts.
- `.github/workflows/ci.yml` — Java 21 CI definition.
- `docs/design-notes.md` — engineering trade-offs, production gaps and follow-up exercises.

## Where the lock stops helping

The in-memory ledger uses one lock for all accounts. Even transfers between unrelated accounts wait for each other. Restarting the process loses the balances, journal and retry keys. The journal starts after account creation, so replay needs the opening balances as input.

The [Spring Boot API](spring-api/README.md) explores the same problem with JDBC transactions and row locks in H2 or PostgreSQL. Both versions use simulated accounts. The journal replay check applies to the in-memory version.

This educational project was developed with AI assistance.
