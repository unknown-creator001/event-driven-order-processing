package learning.events;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;
import static org.assertj.core.api.Assertions.*;

/** Real Kafka and PostgreSQL integration tests; no mocked delivery assumptions. */
@SpringBootTest(properties="app.relay.enabled=false")
class EventFlowTest {
    @Autowired OrderService orders;
    @Autowired OutboxRelay relay;
    @Autowired EventProcessor processor;
    @Autowired JdbcTemplate jdbc;
    @Autowired KafkaTemplate<String,String> kafka;
    @Autowired JsonMapper json;
    @Value("${app.topic}") String topic;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    private void await(BooleanSupplier condition) throws InterruptedException {
        long stop=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
        while(!condition.getAsBoolean()&&System.nanoTime()<stop)Thread.sleep(100);
        assertThat(condition.getAsBoolean()).as("eventually observable condition").isTrue();
    }

    @Test void acceptancePersistsOutboxBeforePublishing() throws Exception {
        var order=orders.submit("test-outbox");
        assertThat(order.status()).isEqualTo("ACCEPTED");
        assertThat(jdbc.queryForObject("select count(*) from outbox where order_id=? and published_at is null",Long.class,order.id())).isEqualTo(1);
        relay.publishPending();
        await(()->orders.get(order.id()).status().equals("PROCESSED"));
        assertThat(jdbc.queryForObject("select count(*) from fulfillment_jobs where order_id=?",Long.class,order.id())).isEqualTo(1);
    }

    @Test void duplicateEventDoesNotDuplicateBusinessEffect(){
        var order=orders.submit("test-duplicate");
        OrderEvent event=OrderEvent.accepted(order.id());
        processor.process(event);processor.process(event);
        assertThat(jdbc.queryForObject("select count(*) from processed_events where event_id=?",Long.class,event.eventId())).isEqualTo(1);
        assertThat(jdbc.queryForObject("select count(*) from fulfillment_jobs where order_id=?",Long.class,order.id())).isEqualTo(1);
    }

    @Test void failedBusinessOperationRollsBackInboxMarker(){
        OrderEvent event=OrderEvent.accepted(UUID.randomUUID());
        assertThatThrownBy(()->processor.process(event)).isInstanceOf(IllegalStateException.class);
        assertThat(jdbc.queryForObject("select count(*) from processed_events where event_id=?",Long.class,event.eventId())).isZero();
    }

    @Test void poisonMessageReachesDeadLetterTopic() throws Exception {
        String badPayload="invalid-json-"+UUID.randomUUID();
        Properties props=new Properties();
        props.put("bootstrap.servers",bootstrap);
        props.put("group.id","dlt-test-"+UUID.randomUUID());
        props.put("key.deserializer",StringDeserializer.class);
        props.put("value.deserializer",StringDeserializer.class);
        try(var consumer=new KafkaConsumer<String,String>(props)){
            var partition=new TopicPartition(topic+".DLT",0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            kafka.send(topic,0,UUID.randomUUID().toString(),badPayload).get(10,TimeUnit.SECONDS);
            boolean found=false;
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);
            while(!found&&System.nanoTime()<deadline){
                for(var record:consumer.poll(Duration.ofMillis(500)))if(badPayload.equals(record.value()))found=true;
            }
            assertThat(found).isTrue();
        }
    }
}
