package com.bruno.santana.payout_service.gateway;

import com.bruno.santana.payout_service.exception.NonRetryablePayoutException;
import com.bruno.santana.payout_service.messaging.sqs.PayoutCommandMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Slf4j
@Component
public class WpapPayoutGatewayClient implements PayoutGatewayClient {

    private final RestClient p2aRestClient;
    private final CircuitBreaker p2aCircuitBreaker;
    private final Retry p2aRetry;

    public WpapPayoutGatewayClient(
            RestClient p2aRestClient,
            CircuitBreaker p2aCircuitBreaker,
            Retry p2aRetry) {
        this.p2aRestClient = p2aRestClient;
        this.p2aCircuitBreaker = p2aCircuitBreaker;
        this.p2aRetry = p2aRetry;
    }

    @Override
    public void sendToP2a(PayoutCommandMessage command) {
        Runnable executePost = () -> {
            P2aStatusUpdateRequest requestBody = new P2aStatusUpdateRequest(
                    command.payoutId(),
                    "PAYOUT_APPROVED",
                    "Payout command accepted by payout-service"
            );

            log.info("Chamando P2A POST /webhooks/p2a/status-updates | payoutId={} | correlationId={}",
                    command.payoutId(), command.correlationId());

            p2aRestClient.post()
                    .uri("/webhooks/p2a/status-updates")
                    .header("X-Correlation-Id", command.correlationId())
                    .body(requestBody)
                    .retrieve()
                    .onStatus(HttpStatusCode::is4xxClientError, (req, res) -> {
                        throw new NonRetryablePayoutException(
                                "P2A rejeitou a requisição com HTTP " + res.getStatusCode().value()
                        );
                    })
                    .toBodilessEntity();

            log.info("P2A respondeu com sucesso (202 Accepted) | payoutId={}", command.payoutId());
        };

        // CircuitBreaker por dentro (contabiliza cada tentativa) e Retry por fora (300ms de backoff)
        Runnable resilientCall = Retry.decorateRunnable(
                p2aRetry,
                CircuitBreaker.decorateRunnable(p2aCircuitBreaker, executePost)
        );

        resilientCall.run();
    }
}
