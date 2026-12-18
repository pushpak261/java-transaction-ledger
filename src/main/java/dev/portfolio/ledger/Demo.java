package dev.portfolio.ledger;

import java.time.Clock;
import java.util.Currency;

public final class Demo {
    public static void main(String[] args) {
        Ledger ledger = new Ledger(Currency.getInstance("INR"), Clock.systemUTC());
        ledger.openAccount("alice", 10_000);
        ledger.openAccount("bob", 2_000);
        var request = new Ledger.TransferRequest("example-001", "alice", "bob", 1_250);
        var receipt = ledger.transfer(request);
        var replay = ledger.transfer(request);

        System.out.println("Same receipt on retry: " + receipt.equals(replay));
        var state = ledger.snapshot();
        System.out.println("Balances (paise): " + state.balances());
        System.out.println("Journal entries: " + state.entries().size());
        System.out.println("Net journal delta: " + state.entries().stream().mapToLong(Ledger.Entry::deltaMinor).sum());
    }
}
