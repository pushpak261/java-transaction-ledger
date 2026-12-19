package dev.portfolio.ledger.api;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ActivityProjection {
    private final JdbcTemplate db;

    public ActivityProjection(JdbcTemplate db) {
        this.db = db;
    }

    @Transactional
    public void accept(String id) {
        // Serialize duplicate deliveries for this receipt, without taking the global writer lock.
        var rows = db.queryForList("SELECT transfer_id FROM transfers WHERE transfer_id = ? FOR UPDATE",
                String.class, id);
        if (rows.isEmpty()) throw new IllegalArgumentException("Missing transfer");
        db.update("""
                INSERT INTO transfer_activity (transfer_id, source_id, target_id, amount_minor)
                SELECT transfer_id, source_id, target_id, amount_minor FROM transfers
                WHERE transfer_id = ? AND NOT EXISTS
                    (SELECT 1 FROM transfer_activity WHERE transfer_id = ?)
                """, id, id);
    }
}
