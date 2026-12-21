package learning.events;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The inbox gate is a unique constraint keyed by event ID. Inserting the
 * marker and doing the business work must share one database transaction.
 */
@Service
public class EventProcessor {
    private final JdbcTemplate jdbc;
    public EventProcessor(JdbcTemplate jdbc){this.jdbc=jdbc;}

    @Transactional
    public void process(OrderEvent event){
        int inserted=jdbc.update("insert into processed_events(event_id) values (?) on conflict do nothing",event.eventId());
        if(inserted==0)return; // Duplicate delivery: already processed, acknowledge safely.
        int updated=jdbc.update("update orders set status='PROCESSED' where id=?",event.orderId());
        if(updated!=1)throw new IllegalStateException("Order does not exist yet.");
        // A business-level unique order ID also prevents duplicate fulfillment jobs.
        jdbc.update("insert into fulfillment_jobs(order_id) values (?) on conflict do nothing",event.orderId());
        // If either write fails, the inbox marker rolls back so retry is possible.
    }
}
