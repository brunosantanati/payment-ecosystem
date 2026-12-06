package com.bruno.santana.p2a.integration;

import com.bruno.santana.p2a.api.dto.P2aWebhookRequest;
import com.bruno.santana.p2a.messaging.PayoutStatusProducer;
import com.bruno.santana.p2a.messaging.avro.PayoutStatus;
import com.bruno.santana.p2a.messaging.avro.PayoutStatusUpdatedEvent;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class PayoutStatusProducerIntegrationTest {

    // URL especial da Confluent que usa um Schema Registry em memória na mesma JVM
    private static final String MOCK_SCHEMA_REGISTRY_URL = "mock://p2a-integration-test";

    @Container
    static KafkaContainer kafkaContainer = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:3.8.0"));

    @LocalServerPort
    private int port;

    @Value("${app.kafka.topics.payout-status}")
    private String topicName;

    @Autowired
    private PayoutStatusProducer producer;

    private KafkaConsumer<String, PayoutStatusUpdatedEvent> testConsumer;
    private RestClient restClient;

    @DynamicPropertySource
    static void overrideKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
        registry.add("spring.kafka.producer.properties.schema.registry.url", () -> MOCK_SCHEMA_REGISTRY_URL);
    }

    @BeforeEach
    void setUp() {
        restClient = RestClient.builder()
                .baseUrl("http://localhost:" + port)
                .build();

        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "p2a-integration-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class,
                KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL,
                KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true
        );

        testConsumer = new KafkaConsumer<>(consumerProps);
        testConsumer.subscribe(Collections.singletonList(topicName));
        testConsumer.poll(Duration.ofMillis(500));
    }

    @AfterEach
    void tearDown() {
        if (testConsumer != null) {
            testConsumer.close();
        }
    }

    @Test
    void devePublicarEventoNoTopicoKafkaQuandoWebhookForChamado() {
        String payoutId = "pay_kafka_" + UUID.randomUUID();
        P2aWebhookRequest request = new P2aWebhookRequest(
                payoutId,
                PayoutStatus.PAYOUT_APPROVED,
                "Cleared by Wero scheme"
        );

        var response = restClient.post()
                .uri("/webhooks/p2a/status-updates")
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .retrieve()
                .toBodilessEntity();

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        ConsumerRecord<String, PayoutStatusUpdatedEvent> record = pollForRecordWithKey(payoutId, Duration.ofSeconds(10));

        assertThat(record).isNotNull();
        assertThat(record.key()).isEqualTo(payoutId);

        PayoutStatusUpdatedEvent event = record.value();
        assertThat(event.getEventId()).isNotNull();
        assertThat(event.getPayoutId()).isEqualTo(payoutId);
        assertThat(event.getStatus()).isEqualTo(PayoutStatus.PAYOUT_APPROVED);
        assertThat(event.getReason()).isEqualTo("Cleared by Wero scheme");
        assertThat(event.getOccurredAt()).isNotNull();
    }

    @Test
    void devePublicarEventoDiretamentePeloProducerComChaveDeParticaoIgualAoPayoutId() {
        String payoutId = "pay_direct_" + UUID.randomUUID();
        // truncatedTo(MILLIS) porque o logicalType timestamp-millis do Avro tem precisão de milissegundos
        Instant nowMillis = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        PayoutStatusUpdatedEvent event = PayoutStatusUpdatedEvent.newBuilder()
                .setEventId(UUID.randomUUID())
                .setPayoutId(payoutId)
                .setStatus(PayoutStatus.PAYOUT_REJECTED)
                .setReason("INVALID_IBAN")
                .setOccurredAt(nowMillis)
                .build();

        producer.publish(event);

        ConsumerRecord<String, PayoutStatusUpdatedEvent> record = pollForRecordWithKey(payoutId, Duration.ofSeconds(10));

        assertThat(record).isNotNull();
        assertThat(record.key()).isEqualTo(payoutId);

        PayoutStatusUpdatedEvent consumed = record.value();
        assertThat(consumed.getEventId()).isEqualTo(event.getEventId());
        assertThat(consumed.getStatus()).isEqualTo(PayoutStatus.PAYOUT_REJECTED);
        assertThat(consumed.getReason()).isEqualTo("INVALID_IBAN");
        assertThat(consumed.getOccurredAt()).isEqualTo(nowMillis);
    }

    private ConsumerRecord<String, PayoutStatusUpdatedEvent> pollForRecordWithKey(String expectedKey, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();

        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, PayoutStatusUpdatedEvent> records = testConsumer.poll(Duration.ofMillis(300));
            for (ConsumerRecord<String, PayoutStatusUpdatedEvent> record : records) {
                if (expectedKey.equals(record.key())) {
                    return record;
                }
            }
        }
        return null;
    }
}