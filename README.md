# Java Transaction Ledger

A dependency-free Java 21 **educational transaction ledger** that models transfers between accounts, balanced journal entries, idempotent requests and concurrent balance updates.

This is an independent, AI-assisted portfolio reference implementation for studying backend engineering concepts. It does not connect to any bank, payment network, real account or financial service.

## Run it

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

## Design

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

The repository includes 12 dependency-free Java tests. They were run against the implementation using Java 21 during project creation; all passed. The GitHub Actions workflow makes these checks repeatable.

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

## Important limitations

This is a single-process in-memory model, not a production financial system. Account-opening balances are simulation inputs, and the in-memory journal only records subsequent transfers. The lock is not a distributed transaction mechanism; process crashes lose state. It does not provide persistence, authentication, settlements, FX, real payment processing, compliance controls or a security certification.

The next iteration would use a transactional database, unique idempotency constraints, durable journal entries and integration tests with real database concurrency.

## Spring Boot extension

See [the transactional REST API](spring-api/README.md) for a separate JDBC/H2 implementation, database locking, idempotency and integration tests. It is still a local educational simulation, not a real payment service.
