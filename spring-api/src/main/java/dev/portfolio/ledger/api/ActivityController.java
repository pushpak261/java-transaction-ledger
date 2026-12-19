package dev.portfolio.ledger.api;

import java.math.BigDecimal;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.security.access.prepost.PreAuthorize;

@RestController
@RequestMapping("/api/v1")
public class ActivityController {
    private final JdbcTemplate db;
    private final TransferService transfers;

    public ActivityController(JdbcTemplate db, TransferService transfers) {
        this.db = db;
        this.transfers = transfers;
    }

    public record Activity(long transferCount, BigDecimal sentMinor, BigDecimal receivedMinor) {}

    @PreAuthorize("hasRole('AUDITOR') or #p0 == authentication.name")
    @GetMapping("/accounts/{id}/activity")
    public Activity activity(@PathVariable("id") String id) {
        transfers.balance(id); // Preserve the existing unknown-account response.
        return db.queryForObject("""
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN source_id = ? THEN amount_minor ELSE 0 END), 0),
                       COALESCE(SUM(CASE WHEN target_id = ? THEN amount_minor ELSE 0 END), 0)
                FROM transfer_activity WHERE source_id = ? OR target_id = ?
                """, (rs, n) -> new Activity(rs.getLong(1), rs.getBigDecimal(2), rs.getBigDecimal(3)),
                id, id, id, id);
    }
}
