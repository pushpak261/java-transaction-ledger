package dev.portfolio.ledger.api;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

@Service
public class TransferService {
    private final JdbcTemplate db;

    public TransferService(JdbcTemplate db) {
        this.db = db;
    }

    public record Request(String source, String target, Long amountMinor) {}
    public record Receipt(String transferId, String source, String target, long amountMinor) {}

    @Transactional
    public Receipt transfer(String key, Request request) {
        if (key == null || key.isBlank() || key.length() > 128 ||
                request == null || !validId(request.source()) || !validId(request.target()) ||
                request.source().equals(request.target()) || request.amountMinor() == null ||
                request.amountMinor() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid transfer request");
        }
        Receipt previous = replay(key, request);
        if (previous != null) return previous;

        // Both directions take the same two locks in the same order.
        boolean sourceFirst = request.source().compareTo(request.target()) < 0;
        long first = lockedBalance(sourceFirst ? request.source() : request.target());
        long second = lockedBalance(sourceFirst ? request.target() : request.source());
        long source = sourceFirst ? first : second;
        long target = sourceFirst ? second : first;

        // Another transaction may have committed this request while we waited.
        previous = replay(key, request);
        if (previous != null) return previous;
        long amount = request.amountMinor();
        if (source < amount) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Insufficient funds");
        }
        long updatedTarget;
        try {
            updatedTarget = Math.addExact(target, amount);
        } catch (ArithmeticException ex) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Balance overflow");
        }
        String id = UUID.randomUUID().toString();
        db.update("UPDATE accounts SET balance_minor = ? WHERE account_id = ?", source - amount, request.source());
        db.update("UPDATE accounts SET balance_minor = ? WHERE account_id = ?", updatedTarget, request.target());
        try {
            db.update("INSERT INTO transfers VALUES (?, ?, ?, ?, ?)", key, id, request.source(), request.target(), amount);
        } catch (org.springframework.dao.DuplicateKeyException conflict) {
            // Disjoint pairs can race on one key. The losing transaction rolls back both updates.
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency key conflict", conflict);
        }
        db.update("INSERT INTO journal_entries VALUES (?, ?, ?)", id, request.source(), -amount);
        db.update("INSERT INTO journal_entries VALUES (?, ?, ?)", id, request.target(), amount);
        db.update("INSERT INTO transfer_outbox (transfer_id) VALUES (?)", id);
        return new Receipt(id, request.source(), request.target(), amount);
    }

    private Receipt replay(String key, Request request) {
        var existing = db.query("""
                SELECT transfer_id, source_id, target_id, amount_minor
                FROM transfers WHERE request_key = ?
                """, (rs, n) -> new Receipt(rs.getString(1), rs.getString(2),
                rs.getString(3), rs.getLong(4)), key);
        if (!existing.isEmpty()) {
            var receipt = existing.getFirst();
            if (!receipt.source().equals(request.source()) ||
                    !receipt.target().equals(request.target()) || receipt.amountMinor() != request.amountMinor()) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency key conflict");
            }
            return receipt;
        }
        return null;
    }

    private long lockedBalance(String id) {
        var values = db.queryForList("SELECT balance_minor FROM accounts WHERE account_id = ? FOR UPDATE",
                Long.class, id);
        if (values.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found");
        return values.getFirst();
    }

    public long balance(String accountId) {
        var balances = db.query("SELECT balance_minor FROM accounts WHERE account_id = ?",
                (rs, n) -> rs.getLong(1), accountId);
        if (balances.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found");
        }
        return balances.getFirst();
    }

    private static boolean validId(String id) {
        return id != null && !id.isBlank() && id.length() <= 64;
    }
}
