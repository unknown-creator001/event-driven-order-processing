package learning.events;

import java.net.URI;
import java.util.UUID;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** POST returns 202 because processing happens asynchronously, not in the request thread. */
@RestController
@RequestMapping("/api/orders")
public class OrderController {
    record Submit(@NotBlank @Size(max=80) String reference){}
    private final OrderService orders;
    public OrderController(OrderService orders){this.orders=orders;}

    @PostMapping
    public ResponseEntity<OrderService.OrderView> submit(@Valid @RequestBody Submit body){
        var order=orders.submit(body.reference().strip());
        return ResponseEntity.accepted().location(URI.create("/api/orders/"+order.id())).body(order);
    }

    @GetMapping("/{id}")
    public OrderService.OrderView get(@PathVariable UUID id){return orders.get(id);}
}
