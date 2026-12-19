package dev.portfolio.ledger.api;

import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class EventRelay {
    private static final Logger log = LoggerFactory.getLogger(EventRelay.class);
    private final JdbcTemplate db;

    private final io.micrometer.observation.ObservationRegistry observations;

    public EventRelay(JdbcTemplate db, io.micrometer.observation.ObservationRegistry observations) {
        this.db = db;
        this.observations = observations;
    }

    // One scheduled worker per demo. Never hold a database transaction over network I/O.
    public void drain(long now, Consumer<String> publish) {
        var pending = db.query("""
                SELECT transfer_id, failures FROM transfer_outbox
                WHERE state = 'PENDING' AND due_ms <= ?
                ORDER BY due_ms, transfer_id LIMIT 25
                """, (rs, n) -> new Pending(rs.getString(1), rs.getInt(2)), now);
        for (var event : pending) {
            try {
                io.micrometer.observation.Observation.createNotStarted("paystream.relay", observations)
                        .observe(() -> publish.accept(event.id()));
            } catch (RuntimeException failure) {
                if (Thread.currentThread().isInterrupted()) return;
                int count = event.failures() + 1;
                String state = count >= 5 ? "DEAD" : "PENDING";
                db.update("""
                        UPDATE transfer_outbox SET failures = ?, state = ?, due_ms = ?
                        WHERE transfer_id = ? AND state = 'PENDING' AND failures = ?
                        """, count, state, now + (1000L << event.failures()), event.id(), event.failures());
                log.warn("Transfer {} delivery attempt {} failed ({})", event.id(), count,
                        failure.getClass().getSimpleName());
                continue;
            }
            // A crash between delivery and this update can cause a repeat delivery.
            db.update("UPDATE transfer_outbox SET state = 'SENT' WHERE transfer_id = ? AND state = 'PENDING'",
                    event.id());
        }
    }

    private record Pending(String id, int failures) {}
}
