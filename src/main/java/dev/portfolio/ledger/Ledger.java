package dev.portfolio.ledger;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

/**
 * In-memory, single-currency transfer ledger for demonstrating domain invariants.
 * Amounts are represented in integer minor units, not floating point.
 */
public final class Ledger {
    public record TransferRequest(String idempotencyKey, String from, String to, long amountMinor) {
        public TransferRequest {
            requireText(idempotencyKey, "idempotencyKey");
            requireText(from, "from");
            requireText(to, "to");
            if (from.equals(to)) throw new IllegalArgumentException("Accounts must differ");
            if (amountMinor <= 0) throw new IllegalArgumentException("Amount must be positive");
        }
    }

    public record Entry(UUID transferId, String accountId, long deltaMinor, Currency currency, Instant recordedAt) {}
    public record Receipt(UUID transferId, TransferRequest request, Currency currency, Instant recordedAt) {}
    public record Snapshot(Map<String, Long> balances, List<Entry> entries) {
        public Snapshot {
            balances = Map.copyOf(balances);
            entries = List.copyOf(entries);
        }
    }

    public static final class IdempotencyConflict extends IllegalStateException {
        public IdempotencyConflict() { super("Idempotency key already belongs to a different request"); }
    }

    public static final class InsufficientFunds extends IllegalStateException {
        public InsufficientFunds() { super("Insufficient funds"); }
    }

    private final Currency currency;
    private final Clock clock;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Long> balances = new LinkedHashMap<>();
    private final Map<String, Receipt> completed = new LinkedHashMap<>();
    private final List<Entry> journal = new ArrayList<>();

    public Ledger(Currency currency, Clock clock) {
        this.currency = Objects.requireNonNull(currency);
        this.clock = Objects.requireNonNull(clock);
        if (currency.getDefaultFractionDigits() < 0) {
            throw new IllegalArgumentException("Currency must have defined minor units");
        }
    }

    /** Set the starting balance of a demo account. Opening balances are not transfers. */
    public void openAccount(String id, long openingMinor) {
        requireText(id, "accountId");
        if (openingMinor < 0) throw new IllegalArgumentException("Opening balance cannot be negative");
        lock.lock();
        try {
            if (balances.containsKey(id)) throw new IllegalArgumentException("Account already exists");
            balances.put(id, openingMinor);
        } finally {
            lock.unlock();
        }
    }

    public Receipt transfer(TransferRequest request) {
        Objects.requireNonNull(request);
        lock.lock();
        try {
            Receipt earlier = completed.get(request.idempotencyKey());
            if (earlier != null) {
                if (!earlier.request().equals(request)) throw new IdempotencyConflict();
                return earlier;
            }

            long fromBalance = requireAccount(request.from());
            long toBalance = requireAccount(request.to());
            if (fromBalance < request.amountMinor()) throw new InsufficientFunds();

            // Complete all fallible arithmetic before mutating ledger state.
            long updatedFrom = Math.subtractExact(fromBalance, request.amountMinor());
            long updatedTo = Math.addExact(toBalance, request.amountMinor());
            UUID id = UUID.randomUUID();
            Instant timestamp = clock.instant();
            Receipt receipt = new Receipt(id, request, currency, timestamp);
            Entry debit = new Entry(id, request.from(), -request.amountMinor(), currency, timestamp);
            Entry credit = new Entry(id, request.to(), request.amountMinor(), currency, timestamp);

            balances.put(request.from(), updatedFrom);
            balances.put(request.to(), updatedTo);
            journal.add(debit);
            journal.add(credit);
            completed.put(request.idempotencyKey(), receipt);
            return receipt;
        } finally {
            lock.unlock();
        }
    }

    /** A consistent immutable view of both balances and journal. */
    public Snapshot snapshot() {
        lock.lock();
        try {
            return new Snapshot(balances, journal);
        } finally {
            lock.unlock();
        }
    }

    private long requireAccount(String id) {
        Long balance = balances.get(id);
        if (balance == null) throw new IllegalArgumentException("Unknown account: " + id);
        return balance;
    }

    private static void requireText(String value, String label) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(label + " is required");
    }
}
