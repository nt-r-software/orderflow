package dev.orderflow.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Separate from the relay so tests can switch the timer off and publish deterministically. */
@Component
@ConditionalOnProperty(name = "orderflow.outbox.scheduled", havingValue = "true", matchIfMissing = true)
class OutboxSchedule {
    private final OutboxRelay relay;

    OutboxSchedule(OutboxRelay relay) {
        this.relay = relay;
    }

    @Scheduled(fixedDelayString = "${orderflow.outbox.delay:1s}")
    void tick() {
        relay.publishPending();
    }
}
