package com.bruno.santana.payout_service.integration;

import com.bruno.santana.payout_service.config.ResilienceConfig;
import com.bruno.santana.payout_service.config.RestClientConfig;
import com.bruno.santana.payout_service.exception.NonRetryablePayoutException;
import com.bruno.santana.payout_service.gateway.WpapPayoutGatewayClient;
import com.bruno.santana.payout_service.messaging.sqs.PayoutCommandMessage;
import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.time.Duration;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.*;

@WireMockTest
class WpapPayoutGatewayClientIntegrationTest {

    private WpapPayoutGatewayClient gatewayClient;
    private CircuitBreaker circuitBreaker;

    @BeforeEach
    void setUp(WireMockRuntimeInfo wmRuntimeInfo) {
        RestClientConfig restClientConfig = new RestClientConfig();
        RestClient restClient = restClientConfig.p2aRestClient(
                RestClient.builder(),
                wmRuntimeInfo.getHttpBaseUrl(),
                Duration.ofMillis(200), // connectTimeout
                Duration.ofMillis(300), // readTimeout
                10,
                5
        );

        ResilienceConfig resilienceConfig = new ResilienceConfig();
        this.circuitBreaker = resilienceConfig.p2aCircuitBreaker(
                10,                      // slidingWindowSize
                4,                       // minimumNumberOfCalls
                50.0f,                   // failureRateThreshold (50%)
                Duration.ofSeconds(15)   // waitDurationInOpenState
        );
        Retry retry = resilienceConfig.p2aRetry(
                2,                       // maxAttempts (1 normal + 1 retry)
                Duration.ofMillis(100)   // waitDuration reduzido no teste
        );

        this.gatewayClient = new WpapPayoutGatewayClient(restClient, circuitBreaker, retry);
    }

    @Test
    void deveFazerRetryESucederNaSegundaTentativaQuandoP2aRetornar503() {
        stubFor(post(urlEqualTo("/webhooks/p2a/status-updates"))
                .inScenario("RetryScenario")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(serverError().withStatus(503))
                .willSetStateTo("SECOND_ATTEMPT"));

        stubFor(post(urlEqualTo("/webhooks/p2a/status-updates"))
                .inScenario("RetryScenario")
                .whenScenarioStateIs("SECOND_ATTEMPT")
                .willReturn(aResponse().withStatus(202)));

        assertThatCode(() -> gatewayClient.sendToP2a(sampleCommand()))
                .doesNotThrowAnyException();

        verify(2, postRequestedFor(urlEqualTo("/webhooks/p2a/status-updates")));
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void deveLancarExcecaoAposEsgotarAsDuasTentativas() {
        stubFor(post(urlEqualTo("/webhooks/p2a/status-updates"))
                .willReturn(serverError().withStatus(500)));

        assertThatThrownBy(() -> gatewayClient.sendToP2a(sampleCommand()))
                .isInstanceOf(HttpServerErrorException.class);

        verify(2, postRequestedFor(urlEqualTo("/webhooks/p2a/status-updates")));
    }

    @Test
    void deveDispararTimeoutNoApacheHttpClientEFazerRetry() {
        stubFor(post(urlEqualTo("/webhooks/p2a/status-updates"))
                .willReturn(aResponse()
                        .withStatus(202)
                        .withFixedDelay(600)));

        assertThatThrownBy(() -> gatewayClient.sendToP2a(sampleCommand()))
                .isInstanceOf(ResourceAccessException.class);

        verify(2, postRequestedFor(urlEqualTo("/webhooks/p2a/status-updates")));
    }

    @Test
    void deveAbrirCircuitBreakerAposAtingirTaxaDeFalhasEBloquearNovasChamadas() {
        stubFor(post(urlEqualTo("/webhooks/p2a/status-updates"))
                .willReturn(serverError().withStatus(500)));

        assertThatThrownBy(() -> gatewayClient.sendToP2a(sampleCommand()))
                .isInstanceOf(HttpServerErrorException.class);
        assertThatThrownBy(() -> gatewayClient.sendToP2a(sampleCommand()))
                .isInstanceOf(HttpServerErrorException.class);

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        assertThatThrownBy(() -> gatewayClient.sendToP2a(sampleCommand()))
                .isInstanceOf(CallNotPermittedException.class);

        verify(4, postRequestedFor(urlEqualTo("/webhooks/p2a/status-updates")));
    }

    @Test
    void naoDeveFazerRetryNemAbrirCircuitoQuandoP2aRetornar400() {
        stubFor(post(urlEqualTo("/webhooks/p2a/status-updates"))
                .willReturn(badRequest()));

        assertThatThrownBy(() -> gatewayClient.sendToP2a(sampleCommand()))
                .isInstanceOf(NonRetryablePayoutException.class);

        verify(1, postRequestedFor(urlEqualTo("/webhooks/p2a/status-updates")));
        assertThat(circuitBreaker.getMetrics().getNumberOfFailedCalls()).isZero();
    }

    private PayoutCommandMessage sampleCommand() {
        return new PayoutCommandMessage(
                "pay_wm_001",
                "corr_wm_001",
                "WERO",
                new BigDecimal("150.00"),
                "EUR",
                "DE89370400440532013000"
        );
    }
}
