package dev.portfolio.ledger.api;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.scheduling.annotation.*;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@EnableScheduling
public class EventWorker {
    static final String TOPIC = "ledger.transfer-posted.v1";

    static final String DLT = TOPIC + ".DLT";

    @Bean
    @Profile("kafka")
    NewTopic transferTopic() {
        return TopicBuilder.name(TOPIC).partitions(1).replicas(1).build();
    }

    @Bean
    @Profile("kafka")
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(DLT).partitions(1).replicas(1).build();
    }

    @Bean
    @Profile("!kafka")
    Delivery localDelivery(ActivityProjection projection) {
        return projection::accept;
    }

    @Bean
    @Profile("kafka")
    Delivery kafkaDelivery(KafkaTemplate<Object, Object> kafka) {
        return id -> {
            try {
                kafka.send(TOPIC, id, id).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (ExecutionException | TimeoutException e) {
                throw new IllegalStateException(e);
            }
        };
    }

    @Bean
    @Profile("kafka")
    DefaultErrorHandler retryConsumer(KafkaTemplate<Object, Object> kafka) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, failure) -> new TopicPartition(DLT, record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        return new DefaultErrorHandler(recoverer, new FixedBackOff(500L, 2L));
    }

    @Bean
    @Profile("kafka")
    Subscriber subscriber(ActivityProjection projection, ObservationRegistry observations) {
        return new Subscriber(projection, observations);
    }

    public record Subscriber(ActivityProjection projection, ObservationRegistry observations) {
        @KafkaListener(topics = TOPIC, groupId = "ledger-activity-v1")
        public void receive(String id) {
            Observation.createNotStarted("paystream.projection", observations).observe(() -> projection.accept(id));
        }
    }

    interface Delivery extends Consumer<String> {}

    @Bean
    @ConditionalOnProperty(name = "ledger.worker", matchIfMissing = true, havingValue = "true")
    Poller poller(EventRelay relay, Delivery delivery) {
        return new Poller(relay, delivery);
    }

    public record Poller(EventRelay relay, Delivery delivery) {
        @Scheduled(fixedDelay = 1000)
        public void poll() {
            relay.drain(System.currentTimeMillis(), delivery);
        }
    }
}
