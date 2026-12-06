package com.bruno.santana.p2a.messaging;

import com.bruno.santana.p2a.messaging.avro.PayoutStatusUpdatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class PayoutStatusProducer {

    private final KafkaTemplate<String, PayoutStatusUpdatedEvent> kafkaTemplate;
    private final String topicName;

    public PayoutStatusProducer(
            KafkaTemplate<String, PayoutStatusUpdatedEvent> kafkaTemplate,
            @Value("${app.kafka.topics.payout-status}") String topicName) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    public void publish(PayoutStatusUpdatedEvent event) {
        kafkaTemplate.send(topicName, event.getPayoutId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Falha ao publicar evento {} para payoutId={}", event.getEventId(), event.getPayoutId(), ex);
                    } else {
                        log.info("Evento publicado | topic={} | partition={} | offset={} | payoutId={} | status={}",
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset(),
                                event.getPayoutId(),
                                event.getStatus());
                    }
                });
    }
}