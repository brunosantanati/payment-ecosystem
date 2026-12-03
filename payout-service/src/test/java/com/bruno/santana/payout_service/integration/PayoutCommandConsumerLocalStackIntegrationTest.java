package com.bruno.santana.payout_service.integration;

import com.bruno.santana.payout_service.domain.PayoutStatus;
import com.bruno.santana.payout_service.gateway.WpapPayoutGatewayClient;
import com.bruno.santana.payout_service.repository.PayoutRequestRepository;
import io.awspring.cloud.sqs.listener.MessageListenerContainerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClientResponseException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.PurgeQueueRequest;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@Testcontainers
@SpringBootTest
class PayoutCommandConsumerLocalStackIntegrationTest {

    private static final String QUEUE_NAME = "payment-ecosystem-payout-commands";
    private static final String DLQ_NAME = "payment-ecosystem-payout-commands-dlq";

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("payout_db")
            .withUsername("payout_user")
            .withPassword("payout_pass");

    @Container
    static final LocalStackContainer localStack = new LocalStackContainer(
            DockerImageName.parse("localstack/localstack:3.8.1"))
            .withServices(LocalStackContainer.Service.SQS);

    private static String mainQueueUrl;
    private static String dlqUrl;

    @Autowired
    private SqsAsyncClient sqsAsyncClient;

    @Autowired
    private PayoutRequestRepository payoutRequestRepository;

    @MockitoBean
    private WpapPayoutGatewayClient gatewayClient;

    @BeforeAll
    static void setupQueues() throws Exception {
        try (SqsAsyncClient setupClient = SqsAsyncClient.builder()
                .endpointOverride(localStack.getEndpointOverride(LocalStackContainer.Service.SQS))
                .region(Region.of(localStack.getRegion()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(localStack.getAccessKey(), localStack.getSecretKey())))
                .build()) {

            dlqUrl = setupClient.createQueue(CreateQueueRequest.builder()
                            .queueName(DLQ_NAME)
                            .build())
                    .get()
                    .queueUrl();

            String dlqArn = setupClient.getQueueAttributes(r -> r
                            .queueUrl(dlqUrl)
                            .attributeNames(QueueAttributeName.QUEUE_ARN))
                    .get()
                    .attributes()
                    .get(QueueAttributeName.QUEUE_ARN);

            String redrivePolicy = """
                    {"deadLetterTargetArn":"%s","maxReceiveCount":"3"}
                    """.formatted(dlqArn).trim();

            mainQueueUrl = setupClient.createQueue(CreateQueueRequest.builder()
                            .queueName(QUEUE_NAME)
                            .attributes(Map.of(
                                    QueueAttributeName.VISIBILITY_TIMEOUT, "1",
                                    QueueAttributeName.REDRIVE_POLICY, redrivePolicy
                            ))
                            .build())
                    .get()
                    .queueUrl();
        }
    }

    @AfterAll
    static void stopSqsListenersBeforeContainers(@Autowired MessageListenerContainerRegistry registry) {
        registry.stop();
    }

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");

        registry.add("spring.cloud.aws.sqs.endpoint",
                () -> localStack.getEndpointOverride(LocalStackContainer.Service.SQS).toString());
        registry.add("spring.cloud.aws.region.static", localStack::getRegion);
        registry.add("spring.cloud.aws.credentials.access-key", localStack::getAccessKey);
        registry.add("spring.cloud.aws.credentials.secret-key", localStack::getSecretKey);
        registry.add("spring.cloud.aws.sqs.listener.poll-timeout", () -> "1s");
    }

    @BeforeEach
    void cleanState() throws Exception {
        payoutRequestRepository.deleteAll();
        sqsAsyncClient.purgeQueue(PurgeQueueRequest.builder().queueUrl(mainQueueUrl).build()).get();
        sqsAsyncClient.purgeQueue(PurgeQueueRequest.builder().queueUrl(dlqUrl).build()).get();
    }

    @Test
    void deveProcessarComandoComSucessoESalvarNoPostgres() throws Exception {
        doNothing().when(gatewayClient).sendToP2a(any());

        String payload = """
                {
                  "payoutId": "pay_ls_001",
                  "correlationId": "corr_ls_001",
                  "apm": "WERO",
                  "amount": 250.00,
                  "currency": "EUR",
                  "beneficiaryIban": "DE89370400440532013000"
                }
                """;

        sqsAsyncClient.sendMessage(SendMessageRequest.builder()
                .queueUrl(mainQueueUrl)
                .messageBody(payload)
                .build()).get();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var saved = payoutRequestRepository.findById("pay_ls_001");
            assertThat(saved).isPresent();
            assertThat(saved.get().getStatus()).isEqualTo(PayoutStatus.PAYOUT_SENT_TO_P2A);
            verify(gatewayClient, times(1)).sendToP2a(any());
        });
    }

    @Test
    void deveIgnorarMensagemDuplicadaPorIdempotencia() throws Exception {
        doNothing().when(gatewayClient).sendToP2a(any());

        String payload = """
                {
                  "payoutId": "pay_ls_idem_001",
                  "correlationId": "corr_ls_idem_001",
                  "apm": "WERO",
                  "amount": 100.00,
                  "currency": "EUR",
                  "beneficiaryIban": "DE89370400440532013000"
                }
                """;

        for (int i = 0; i < 2; i++) {
            sqsAsyncClient.sendMessage(SendMessageRequest.builder()
                    .queueUrl(mainQueueUrl)
                    .messageBody(payload)
                    .build()).get();
        }

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(payoutRequestRepository.findById("pay_ls_idem_001")).isPresent();
            verify(gatewayClient, times(1)).sendToP2a(any());
        });
    }

    @Test
    void deveRecuperarComSucessoNaSegundaTentativaSalvarNoBancoENaoSujaDlq() throws Exception {
        doThrow(new ResourceAccessException("P2A ReadTimeoutException", new SocketTimeoutException("Read timed out")))
                .doNothing()
                .when(gatewayClient).sendToP2a(any());

        String payload = """
                {
                  "payoutId": "pay_ls_retry_001",
                  "correlationId": "corr_ls_retry_001",
                  "apm": "WERO",
                  "amount": 300.00,
                  "currency": "EUR",
                  "beneficiaryIban": "DE89370400440532013000"
                }
                """;

        sqsAsyncClient.sendMessage(SendMessageRequest.builder()
                .queueUrl(mainQueueUrl)
                .messageBody(payload)
                .build()).get();

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            var saved = payoutRequestRepository.findById("pay_ls_retry_001");
            assertThat(saved).isPresent();
            assertThat(saved.get().getStatus()).isEqualTo(PayoutStatus.PAYOUT_SENT_TO_P2A);
            verify(gatewayClient, times(2)).sendToP2a(any());
        });

        List<Message> dlqMessages = sqsAsyncClient.receiveMessage(ReceiveMessageRequest.builder()
                        .queueUrl(dlqUrl)
                        .waitTimeSeconds(1)
                        .build())
                .get()
                .messages();

        assertThat(dlqMessages).isEmpty();
    }

    @Test
    void deveRetentarTresVezesEMoverParaDlqQuandoOcorrerFalhaTransiente() throws Exception {
        doThrow(new RestClientResponseException(
                "Service Unavailable", 503, "Service Unavailable", null, new byte[0], StandardCharsets.UTF_8))
                .when(gatewayClient).sendToP2a(any());

        String payload = """
                {
                  "payoutId": "pay_ls_dlq_001",
                  "correlationId": "corr_ls_dlq_001",
                  "apm": "WERO",
                  "amount": 500.00,
                  "currency": "EUR",
                  "beneficiaryIban": "DE89370400440532013000"
                }
                """;

        sqsAsyncClient.sendMessage(SendMessageRequest.builder()
                .queueUrl(mainQueueUrl)
                .messageBody(payload)
                .build()).get();

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            List<Message> dlqMessages = sqsAsyncClient.receiveMessage(ReceiveMessageRequest.builder()
                            .queueUrl(dlqUrl)
                            .waitTimeSeconds(1)
                            .build())
                    .get()
                    .messages();

            assertThat(dlqMessages).hasSize(1);
            assertThat(dlqMessages.getFirst().body()).contains("pay_ls_dlq_001");
            verify(gatewayClient, times(3)).sendToP2a(any());
        });

        assertThat(payoutRequestRepository.findById("pay_ls_dlq_001")).isEmpty();
    }
}