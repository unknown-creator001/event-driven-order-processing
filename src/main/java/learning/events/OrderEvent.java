package learning.events;

import java.util.UUID;

/**
 * A versioned event contract. Event ID identifies one fact across retries;
 * order ID is the Kafka partition key. Consumers must tolerate duplicates.
 */
public record OrderEvent(UUID eventId,UUID orderId,String type,int version) {
    public static OrderEvent accepted(UUID orderId){
        return new OrderEvent(UUID.randomUUID(),orderId,"ORDER_ACCEPTED",1);
    }

    public void validate(String key){
        if(eventId==null||orderId==null||!"ORDER_ACCEPTED".equals(type)||version!=1
                ||!orderId.toString().equals(key)) throw new IllegalArgumentException("Malformed or unsupported event.");
    }
}
