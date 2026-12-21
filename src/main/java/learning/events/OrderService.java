package learning.events;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Accept an order asynchronously. Return ACCEPTED before fulfillment completes. */
@Service
public class OrderService {
    public record OrderView(UUID id,String reference,String status) {}
    private final JdbcTemplate jdbc;
    private final JsonMapper json;
    public OrderService(JdbcTemplate jdbc,JsonMapper json){this.jdbc=jdbc;this.json=json;}

    /** Never send to Kafka inside this request. Write an outbox row in the SAME transaction. */
    @Transactional
    public OrderView submit(String ref){
        // TODO: Insert order and serialized outbox record in one transaction.
        throw new UnsupportedOperationException("TODO implementation");
    }

    @Transactional(readOnly=true)
    public OrderView get(UUID id){
        return jdbc.query("select id,reference,status from orders where id=?",
                (rs,n)->new OrderView(rs.getObject("id",UUID.class),rs.getString("reference"),rs.getString("status")),id)
                .stream().findFirst().orElseThrow(()->ApiException.missing("Order not found."));
    }
}
