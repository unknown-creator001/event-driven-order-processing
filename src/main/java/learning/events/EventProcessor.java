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
        // TODO: Claim event ID, skip duplicates, update order and insert fulfillment job atomically.
        throw new UnsupportedOperationException("TODO implementation");
    }
}
