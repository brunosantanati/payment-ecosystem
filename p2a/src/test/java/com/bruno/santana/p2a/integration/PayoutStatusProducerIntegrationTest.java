package com.bruno.santana.p2a.messaging;

import com.bruno.santana.p2a.api.dto.P2aWebhookRequest;
import com.bruno.santana.p2a.domain.PayoutStatus;
import com.bruno.santana.p2a.messaging.event.PayoutStatusUpdatedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class PayoutStatusProducerIntegrationTest {

    // Imagem oficial Apache Kafka em modo KRaft (sem Zookeeper, startup em ~2s)
    @Container
    static KafkaContainer kafkaContainer = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:3.8.0"));

    @LocalServerPort
    private int port;

    @Value("${app.kafka.topics.payout-status}")
    private String topicName;

    @Autowired
    private PayoutStatusProducer producer;

    @Autowired
    private ObjectMapper objectMapper;

    private KafkaConsumer<String, String> testConsumer;
    private RestClient restClient;

    @DynamicPropertySource
    static void overrideKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafkaContainer::getBootstrapServers);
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
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );

        testConsumer = new KafkaConsumer<>(consumerProps);
        testConsumer.subscribe(Collections.singletonList(topicName));

        // Força a atribuição inicial das partições antes do envio da mensagem
        testConsumer.poll(Duration.ofMillis(500));
    }

    @AfterEach
    void tearDown() {
        if (testConsumer != null) {
            testConsumer.close();
        }
    }

    @Test
    void devePublicarEventoNoTopicoKafkaQuandoWebhookForChamado() throws Exception {
        String payoutId = "pay_kafka_" + UUID.randomUUID();
        P2aWebhookRequest request = new P2aWebhookRequest(
                payoutId,
                PayoutStatus.PAYOUT_APPROVED,
                "Cleared by Wero scheme"
        );

        // 1. Dispara o endpoint HTTP real do P2aWebhookController
        var response = restClient.post()
                .uri("/webhooks/p2a/status-updates")
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .retrieve()
                .toBodilessEntity();

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        // 2. Consome a mensagem publicada no tópico real do Kafka
        ConsumerRecord<String, String> record = pollForRecordWithKey(payoutId, Duration.ofSeconds(10));

        assertThat(record).isNotNull();
        assertThat(record.key()).isEqualTo(payoutId);

        PayoutStatusUpdatedEvent event = objectMapper.readValue(record.value(), PayoutStatusUpdatedEvent.class);
        assertThat(event.eventId()).isNotNull();
        assertThat(event.payoutId()).isEqualTo(payoutId);
        assertThat(event.status()).isEqualTo(PayoutStatus.PAYOUT_APPROVED);
        assertThat(event.reason()).isEqualTo("Cleared by Wero scheme");
        assertThat(event.occurredAt()).isNotNull();
    }

    @Test
    void devePublicarEventoDiretamentePeloProducerComChaveDeParticaoIgualAoPayoutId() throws Exception {
        String payoutId = "pay_direct_" + UUID.randomUUID();
        PayoutStatusUpdatedEvent event = PayoutStatusUpdatedEvent.of(
                payoutId,
                PayoutStatus.PAYOUT_REJECTED,
                "INVALID_IBAN"
        );

        // Testa o PayoutStatusProducer diretamente
        producer.publish(event);

        ConsumerRecord<String, String> record = pollForRecordWithKey(payoutId, Duration.ofSeconds(10));

        assertThat(record).isNotNull();
        assertThat(record.key()).isEqualTo(payoutId);

        PayoutStatusUpdatedEvent consumed = objectMapper.readValue(record.value(), PayoutStatusUpdatedEvent.class);
        assertThat(consumed.eventId()).isEqualTo(event.eventId());
        assertThat(consumed.status()).isEqualTo(PayoutStatus.PAYOUT_REJECTED);
        assertThat(consumed.reason()).isEqualTo("INVALID_IBAN");
    }

    private ConsumerRecord<String, String> pollForRecordWithKey(String expectedKey, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();

        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = testConsumer.poll(Duration.ofMillis(300));
            for (ConsumerRecord<String, String> record : records) {
                if (expectedKey.equals(record.key())) {
                    return record;
                }
            }
        }
        return null;
    }
}