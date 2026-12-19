package dev.portfolio.ledger;

import java.util.Currency;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Offline verification of the debit-then-credit format emitted by Ledger. */
public final class JournalAudit {
    private JournalAudit() {}

    public static void verify(Map<String, Long> opening, Currency currency, Ledger.Snapshot snapshot) {
        Objects.requireNonNull(currency);
        var balances = new HashMap<>(Map.copyOf(opening));
        if (balances.values().stream().anyMatch(value -> value < 0)) {
            throw new IllegalArgumentException("Negative opening balance");
        }
        var entries = snapshot.entries();
        if (entries.size() % 2 != 0) throw new IllegalStateException("Incomplete transfer");
        var seen = new HashSet<UUID>();
        for (int i = 0; i < entries.size(); i += 2) {
            var debit = entries.get(i);
            var credit = entries.get(i + 1);
            if (debit.transferId() == null || !debit.transferId().equals(credit.transferId())
                    || !seen.add(debit.transferId())
                    || debit.recordedAt() == null || !debit.recordedAt().equals(credit.recordedAt())
                    || !currency.equals(debit.currency()) || !currency.equals(credit.currency())
                    || debit.deltaMinor() >= 0 || credit.deltaMinor() <= 0
                    || debit.deltaMinor() != -credit.deltaMinor()
                    || !balances.containsKey(debit.accountId()) || !balances.containsKey(credit.accountId())
                    || debit.accountId().equals(credit.accountId())) {
                throw new IllegalStateException("Invalid transfer at entry " + i);
            }
            long remaining = balances.get(debit.accountId()) + debit.deltaMinor();
            if (remaining < 0) throw new IllegalStateException("Overdraft at entry " + i);
            balances.put(debit.accountId(), remaining);
            balances.merge(credit.accountId(), credit.deltaMinor(), Math::addExact);
        }
        if (!balances.equals(snapshot.balances())) {
            throw new IllegalStateException("Journal does not reconcile with account balances");
        }
    }
}
