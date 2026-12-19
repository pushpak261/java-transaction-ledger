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
        // Deliberate demo trade-off: serialize all writes using a database row lock.
        // Unlike a JVM mutex, the lock belongs to the database transaction.
        db.queryForObject("SELECT id FROM ledger_mutex WHERE id = 1 FOR UPDATE", Integer.class);
        var existing = db.query("""
                SELECT transfer_id, source_id, target_id, amount_minor
                FROM transfers WHERE request_key = ?
                """, (rs, n) -> new Receipt(rs.getString(1), rs.getString(2),
                rs.getString(3), rs.getLong(4)), key);
        long amount = request.amountMinor();
        if (!existing.isEmpty()) {
            var receipt = existing.getFirst();
            if (!receipt.source().equals(request.source()) ||
                    !receipt.target().equals(request.target()) || receipt.amountMinor() != amount) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency key conflict");
            }
            return receipt;
        }
        long source = balance(request.source());
        long target = balance(request.target());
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
        db.update("INSERT INTO transfers VALUES (?, ?, ?, ?, ?)", key, id, request.source(), request.target(), amount);
        db.update("INSERT INTO journal_entries VALUES (?, ?, ?)", id, request.source(), -amount);
        db.update("INSERT INTO journal_entries VALUES (?, ?, ?)", id, request.target(), amount);
        db.update("INSERT INTO transfer_outbox (transfer_id) VALUES (?)", id);
        return new Receipt(id, request.source(), request.target(), amount);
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
