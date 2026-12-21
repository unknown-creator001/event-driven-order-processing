package learning.events;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Scheduling lives in a separate bean so calls pass through the relay's transaction proxy. */
@Component
@ConditionalOnProperty(name="app.relay.enabled",havingValue="true",matchIfMissing=true)
public class RelayScheduler {
    private final OutboxRelay relay;
    public RelayScheduler(OutboxRelay relay){this.relay=relay;}
    @Scheduled(fixedDelay=1000)
    public void tick(){relay.publishPending();}
}
