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
@EmbeddedKafka(partitions = 1, topics = {EventWorker.TOPIC, EventWorker.DLT}, kraft = true,
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class KafkaDeliveryTest {
    @Autowired TransferService service;
    @Autowired JdbcTemplate db;

    @Autowired org.springframework.kafka.core.KafkaTemplate<Object, Object> kafka;
    @Autowired org.springframework.kafka.test.EmbeddedKafkaBroker broker;

    @Test
    void missingReceiptGoesToDeadLetterTopic() throws Exception {
        var props = org.springframework.kafka.test.utils.KafkaTestUtils.consumerProps("dlt-check", "false", broker);
        try (var consumer = new org.springframework.kafka.core.DefaultKafkaConsumerFactory<String, String>(props,
                new org.apache.kafka.common.serialization.StringDeserializer(),
                new org.apache.kafka.common.serialization.StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, EventWorker.DLT);
            kafka.send(EventWorker.TOPIC, "missing-id", "missing-id").get(10, java.util.concurrent.TimeUnit.SECONDS);
            var record = org.springframework.kafka.test.utils.KafkaTestUtils.getSingleRecord(consumer, EventWorker.DLT,
                    Duration.ofSeconds(30));
            assertEquals("missing-id", record.value());
            var receipt = service.transfer("after-dlt", new TransferService.Request("alice", "bob", 100L));
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertEquals(1, db.queryForObject(
                    "SELECT COUNT(*) FROM transfer_activity WHERE transfer_id=?", Integer.class, receipt.transferId())));
        }
    }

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
