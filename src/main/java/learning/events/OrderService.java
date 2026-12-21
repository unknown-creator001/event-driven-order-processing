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
        UUID id=UUID.randomUUID();
        OrderEvent event=OrderEvent.accepted(id);
        jdbc.update("insert into orders(id,reference,status) values (?,?,'ACCEPTED')",id,ref);
        jdbc.update("insert into outbox(id,order_id,payload) values (?,?,?)",
                event.eventId(),id,json.writeValueAsString(event));
        return new OrderView(id,ref,"ACCEPTED");
    }

    @Transactional(readOnly=true)
    public OrderView get(UUID id){
        return jdbc.query("select id,reference,status from orders where id=?",
                (rs,n)->new OrderView(rs.getObject("id",UUID.class),rs.getString("reference"),rs.getString("status")),id)
                .stream().findFirst().orElseThrow(()->ApiException.missing("Order not found."));
    }
}
