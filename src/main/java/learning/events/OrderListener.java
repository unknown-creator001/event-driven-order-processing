package learning.events;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Listener runs on Kafka consumer threads. We acknowledge only after the
 * processor transaction commits; offset commit failure can cause redelivery.
 */
@Component
public class OrderListener {
    private final EventProcessor processor;
    private final JsonMapper json;
    public OrderListener(EventProcessor processor,JsonMapper json){this.processor=processor;this.json=json;}

    @KafkaListener(topics="${app.topic}",groupId="${app.group}")
    public void consume(String payload,@Header(name=KafkaHeaders.RECEIVED_KEY,required=false) String key){
        OrderEvent event;
        try{
            event=json.readValue(payload,OrderEvent.class);
        }catch(Exception invalid){
            throw new IllegalArgumentException("Invalid event JSON.",invalid);
        }
        if(event==null)throw new IllegalArgumentException("Missing event.");
        event.validate(key);
        processor.process(event);
    }
}
