package dev.portfolio.ledger;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Currency;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public final class LedgerTest {
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);
    private static int passed;

    public static void main(String[] args) throws Exception {
        run("reconcile 1000 transfers and retries", LedgerTest::replay);
        run("reject corrupt journal and balance drift", LedgerTest::corruption);
        run("balanced journal and exact balances", LedgerTest::balanced);
        run("idempotent retry returns original receipt", LedgerTest::idempotent);
        run("changed payload conflicts", LedgerTest::conflict);
        run("insufficient funds leave state unchanged", LedgerTest::insufficient);
        run("unknown account leaves state unchanged", LedgerTest::unknown);
        run("invalid amount, account and key rejected", LedgerTest::invalid);
        run("duplicate account rejected", LedgerTest::duplicateAccount);
        run("credit overflow leaves state unchanged", LedgerTest::overflow);
        run("immutable snapshot is independent", LedgerTest::snapshot);
        run("concurrent identical retries post exactly once", LedgerTest::concurrentRetries);
        run("concurrent distinct transfers do not overspend", LedgerTest::concurrentOverspend);
        run("failed request does not reserve idempotency key", LedgerTest::retryAfterFailure);
        System.out.println("PASS: " + passed + " tests");
    }

    private static Ledger demo(long a, long b) {
        Ledger ledger = new Ledger(Currency.getInstance("INR"), CLOCK);
        ledger.openAccount("a", a);
        ledger.openAccount("b", b);
        return ledger;
    }

    private static Ledger.TransferRequest req(String key, long amount) {
        return new Ledger.TransferRequest(key, "a", "b", amount);
    }

    private static void balanced() {
        var ledger = demo(1000, 200);
        var receipt = ledger.transfer(req("t1", 300));
        var state = ledger.snapshot();
        equal(Map.of("a", 700L, "b", 500L), state.balances());
        equal(2, state.entries().size());
        equal(0L, state.entries().stream().mapToLong(Ledger.Entry::deltaMinor).sum());
        equal(receipt.transferId(), state.entries().getFirst().transferId());
        equal(receipt.transferId(), state.entries().getLast().transferId());
        equal(CLOCK.instant(), receipt.recordedAt());
    }

    private static void idempotent() {
        var ledger = demo(1000, 0);
        var first = ledger.transfer(req("same", 100));
        equal(first, ledger.transfer(req("same", 100)));
        equal(2, ledger.snapshot().entries().size());
    }

    private static void conflict() {
        var ledger = demo(1000, 0);
        ledger.transfer(req("same", 100));
        var before = ledger.snapshot();
        expect(Ledger.IdempotencyConflict.class, () -> ledger.transfer(req("same", 101)));
        equal(before, ledger.snapshot());
    }

    private static void insufficient() {
        var ledger = demo(10, 0);
        var before = ledger.snapshot();
        expect(Ledger.InsufficientFunds.class, () -> ledger.transfer(req("not-enough", 11)));
        equal(before, ledger.snapshot());
    }

    private static void unknown() {
        var ledger = demo(10, 0);
        var before = ledger.snapshot();
        expect(IllegalArgumentException.class, () -> ledger.transfer(new Ledger.TransferRequest("missing", "a", "c", 1)));
        equal(before, ledger.snapshot());
    }

    private static void invalid() {
        expect(IllegalArgumentException.class, () -> req("zero", 0));
        expect(IllegalArgumentException.class, () -> req("negative", -1));
        expect(IllegalArgumentException.class, () -> req(" ", 1));
        expect(IllegalArgumentException.class, () -> new Ledger.TransferRequest("self", "a", "a", 1));
        expect(IllegalArgumentException.class, () -> demo(-1, 0));
    }

    private static void duplicateAccount() {
        var ledger = demo(10, 0);
        expect(IllegalArgumentException.class, () -> ledger.openAccount("a", 99));
        equal(10L, ledger.snapshot().balances().get("a"));
    }

    private static void overflow() {
        var ledger = demo(1, Long.MAX_VALUE);
        var before = ledger.snapshot();
        expect(ArithmeticException.class, () -> ledger.transfer(req("overflow", 1)));
        equal(before, ledger.snapshot());
    }

    private static void snapshot() {
        var ledger = demo(1000, 0);
        var original = ledger.snapshot();
        expect(UnsupportedOperationException.class, () -> original.balances().put("a", 1L));
        ledger.transfer(req("change", 10));
        equal(1000L, original.balances().get("a"));
        equal(0, original.entries().size());
        expect(UnsupportedOperationException.class, () -> ledger.snapshot().entries().clear());
    }

    private static void concurrentRetries() throws Exception {
        var ledger = demo(1000, 0);
        List<Callable<Ledger.Receipt>> work = new ArrayList<>();
        for (int i = 0; i < 64; i++) work.add(() -> ledger.transfer(req("same-key", 100)));
        try (var pool = Executors.newFixedThreadPool(8)) {
            var ids = new HashSet<>();
            for (Future<Ledger.Receipt> future : pool.invokeAll(work)) ids.add(future.get().transferId());
            equal(1, ids.size());
        }
        equal(Map.of("a", 900L, "b", 100L), ledger.snapshot().balances());
        equal(2, ledger.snapshot().entries().size());
    }

    private static void concurrentOverspend() throws Exception {
        var ledger = demo(1000, 0);
        List<Callable<Boolean>> work = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            String key = "concurrent-" + i;
            work.add(() -> {
                try { ledger.transfer(req(key, 20)); return true; }
                catch (Ledger.InsufficientFunds e) { return false; }
            });
        }
        int successes = 0;
        try (var pool = Executors.newFixedThreadPool(12)) {
            for (Future<Boolean> future : pool.invokeAll(work)) if (future.get()) successes++;
        }
        equal(50, successes);
        var state = ledger.snapshot();
        equal(Map.of("a", 0L, "b", 1000L), state.balances());
        equal(100, state.entries().size());
        equal(0L, state.entries().stream().mapToLong(Ledger.Entry::deltaMinor).sum());
    }

    private static void retryAfterFailure() {
        var ledger = demo(0, 50);
        var request = req("retry", 10);
        expect(Ledger.InsufficientFunds.class, () -> ledger.transfer(request));
        ledger.transfer(new Ledger.TransferRequest("fund", "b", "a", 20));
        ledger.transfer(request);
        equal(Map.of("a", 10L, "b", 40L), ledger.snapshot().balances());
    }

    private static void replay() {
        var ledger = demo(1000, 1000);
        var random = new java.util.Random(42);
        for (int i = 0; i < 1000; i++) {
            var request = random.nextBoolean() ? req("k" + i, 1)
                    : new Ledger.TransferRequest("k" + i, "b", "a", 1);
            equal(ledger.transfer(request), ledger.transfer(request));
        }
        var snapshot = ledger.snapshot();
        equal(2000, snapshot.entries().size());
        JournalAudit.verify(Map.of("a", 1000L, "b", 1000L), snapshot.entries().getFirst().currency(), snapshot);
    }

    private static void corruption() {
        var ledger = demo(100, 0);
        var currency = ledger.transfer(req("first", 10)).currency();
        var opening = Map.of("a", 100L, "b", 0L);
        var entries = ledger.snapshot().entries();
        var debit = entries.getFirst();
        var credit = entries.getLast();
        for (var bad : List.of(
                new Ledger.Snapshot(opening, entries),
                new Ledger.Snapshot(opening, List.of(debit)),
                new Ledger.Snapshot(Map.of("a", 80L, "b", 20L), List.of(debit, credit, debit, credit)),
                new Ledger.Snapshot(Map.of("a", 90L, "b", 11L), List.of(debit,
                        new Ledger.Entry(credit.transferId(), "b", 11, currency, credit.recordedAt()))))) {
            expect(IllegalStateException.class, () -> JournalAudit.verify(opening, currency, bad));
        }
    }

    @FunctionalInterface private interface Checked { void execute() throws Exception; }
    private static void run(String name, Checked test) throws Exception {
        test.execute();
        passed++;
        System.out.println("PASS  " + name);
    }
    private static void equal(Object expected, Object actual) {
        if (!java.util.Objects.equals(expected, actual))
            throw new AssertionError("Expected " + expected + " but was " + actual);
    }
    private static void expect(Class<? extends Throwable> type, Runnable work) {
        try { work.run(); }
        catch (Throwable t) {
            if (type.isInstance(t)) return;
            throw new AssertionError("Expected " + type.getSimpleName() + " but got " + t, t);
        }
        throw new AssertionError("Expected " + type.getSimpleName());
    }
}
