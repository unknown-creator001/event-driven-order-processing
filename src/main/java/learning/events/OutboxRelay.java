package learning.events;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Poll pending outbox rows, send each to Kafka, then mark as published.
 * Crash AFTER broker ack but BEFORE database commit => duplicate on retry.
 * Therefore an outbox provides at-least-once, not exactly-once delivery.
 */
@Service
public class OutboxRelay {
    private record Pending(UUID id,UUID orderId,String payload){}
    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String,String> kafka;
    private final String topic;
    public OutboxRelay(JdbcTemplate jdbc,KafkaTemplate<String,String> kafka,@Value("${app.topic}") String topic){
        this.jdbc=jdbc;this.kafka=kafka;this.topic=topic;
    }

    @Transactional
    public int publishPending(){
        // TODO: Claim bounded pending rows with SKIP LOCKED, await broker acknowledgment, mark published.
        throw new UnsupportedOperationException("TODO implementation");
    }
}
