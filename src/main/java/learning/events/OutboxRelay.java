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
        // SKIP LOCKED prevents two relay workers claiming the same pending row.
        // A bounded batch and a bounded send deadline limit lock duration.
        List<Pending> batch=jdbc.query("""
                select id,order_id,payload from outbox where published_at is null
                order by created_at,id limit 10 for update skip locked
                """,(rs,n)->new Pending(rs.getObject("id",UUID.class),rs.getObject("order_id",UUID.class),rs.getString("payload")));
        for(Pending event:batch){
            try{
                kafka.send(topic,event.orderId().toString(),event.payload()).get(10,TimeUnit.SECONDS);
            }catch(InterruptedException e){
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Relay interrupted; retry later.",e);
            }catch(Exception e){
                // Roll back marks. Some earlier sends may already have reached Kafka.
                throw new IllegalStateException("Broker did not confirm publication; retry later.",e);
            }
            jdbc.update("update outbox set published_at=now() where id=?",event.id());
        }
        return batch.size();
    }
}
