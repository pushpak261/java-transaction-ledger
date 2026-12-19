package dev.portfolio.ledger.api;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest(properties = "spring.datasource.url=jdbc:h2:mem:kafka_test;DB_CLOSE_DELAY=-1")
@ActiveProfiles("kafka")
@DirtiesContext
@EmbeddedKafka(partitions = 1, topics = EventWorker.TOPIC, kraft = true,
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class KafkaDeliveryTest {
    @Autowired TransferService service;
    @Autowired JdbcTemplate db;

    @Test
    void scheduledWorkerDeliversCommittedReceiptThroughKafka() {
        var receipt = service.transfer("broker", new TransferService.Request("alice", "bob", 450L));
        await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
            assertEquals("SENT", db.queryForObject(
                    "SELECT state FROM transfer_outbox WHERE transfer_id = ?", String.class, receipt.transferId()));
            assertEquals(450L, db.queryForObject(
                    "SELECT amount_minor FROM transfer_activity WHERE transfer_id = ?", Long.class,
                    receipt.transferId()).longValue());
        });
    }
}
