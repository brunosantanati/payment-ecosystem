package com.bruno.santana.payout_service.messaging.kafka;

import com.bruno.santana.p2a.messaging.avro.PayoutStatus;
import com.bruno.santana.p2a.messaging.avro.PayoutStatusUpdatedEvent;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PayoutStatusConsumer {

    private static final Logger log = LoggerFactory.getLogger(PayoutStatusConsumer.class);

    @KafkaListener(
            topics = "${app.kafka.topics.payout-status}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(ConsumerRecord<String, PayoutStatusUpdatedEvent> record) {
        PayoutStatusUpdatedEvent event = record.value();

        UUID eventId = event.getEventId();
        String payoutId = event.getPayoutId();
        PayoutStatus status = event.getStatus();
        String reason = event.getReason();
        Instant occurredAt = event.getOccurredAt();

        log.info("Evento Avro recebido: eventId={}, payoutId={}, status={}, reason={}, occurredAt={}",
                eventId, payoutId, status, reason, occurredAt);

        // Chame aqui o seu serviço de atualização de estado do payout no banco
    }
}
