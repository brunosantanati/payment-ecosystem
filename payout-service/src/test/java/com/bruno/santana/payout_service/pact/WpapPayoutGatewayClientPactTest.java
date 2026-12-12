package com.bruno.santana.payout_service.pact;

import au.com.dius.pact.consumer.MockServer;
import au.com.dius.pact.consumer.dsl.LambdaDsl;
import au.com.dius.pact.consumer.dsl.PactDslWithProvider;
import au.com.dius.pact.consumer.junit5.PactConsumerTestExt;
import au.com.dius.pact.consumer.junit5.PactTestFor;
import au.com.dius.pact.core.model.PactSpecVersion;
import au.com.dius.pact.core.model.RequestResponsePact;
import au.com.dius.pact.core.model.annotations.Pact;
import com.bruno.santana.payout_service.gateway.WpapPayoutGatewayClient;
import com.bruno.santana.payout_service.messaging.sqs.PayoutCommandMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;

import java.math.BigDecimal;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;

@ExtendWith(PactConsumerTestExt.class)
@PactTestFor(providerName = "p2a", pactVersion = PactSpecVersion.V3)
class WpapPayoutGatewayClientPactTest {

    @Pact(consumer = "payout-service")
    public RequestResponsePact createPayoutStatusUpdatePact(PactDslWithProvider builder) {
        return builder
                .given("p2a webhook endpoint is available")
                .uponReceiving("a valid payout command sent to P2A webhook")
                .path("/webhooks/p2a/status-updates")
                .method("POST")
                .headers(Map.of(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE))
                .body(LambdaDsl.newJsonBody(body -> {
                    body.stringType("payoutId", "pay_pact_001");
                    body.stringMatcher("status", "PAYOUT_RECEIVED|PAYOUT_APPROVED|PAYOUT_REJECTED|PAYOUT_RETURNED", "PAYOUT_RECEIVED");
                    body.stringType("reason", "Payout command accepted by payout-service");
                }).build())
                .willRespondWith()
                .status(202)
                .toPact();
    }

    @Test
    @PactTestFor(pactMethod = "createPayoutStatusUpdatePact")
    void deveCumprirContratoAoEnviarPayoutParaP2a(MockServer mockServer) {
        RestClient restClient = RestClient.builder()
                .baseUrl(mockServer.getUrl())
                .defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .build();

        WpapPayoutGatewayClient client = new WpapPayoutGatewayClient(
                restClient,
                CircuitBreaker.ofDefaults("p2aGateway"),
                Retry.ofDefaults("p2aGateway")
        );

        PayoutCommandMessage command = new PayoutCommandMessage(
                "pay_pact_001",
                "corr_pact_001",
                "WERO",
                new BigDecimal("250.00"),
                "EUR",
                "DE89370400440532013000"
        );

        assertThatCode(() -> client.sendToP2a(command)).doesNotThrowAnyException();
    }
}