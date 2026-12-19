package dev.portfolio.ledger.api;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class OutboxMetrics {
    public OutboxMetrics(MeterRegistry registry, JdbcTemplate db) {
        for (String state : java.util.List.of("PENDING", "SENT", "DEAD")) {
            Gauge.builder("paystream.outbox.events", db, jdbc ->
                    jdbc.queryForObject("SELECT COUNT(*) FROM transfer_outbox WHERE state=?", Long.class, state))
                .tag("state", state.toLowerCase(java.util.Locale.ROOT)).register(registry);
        }
    }
}
