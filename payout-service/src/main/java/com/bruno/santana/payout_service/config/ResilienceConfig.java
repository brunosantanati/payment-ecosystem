package com.bruno.santana.payout_service.config;

import com.bruno.santana.payout_service.exception.NonRetryablePayoutException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.time.Duration;

@Configuration
public class ResilienceConfig {

    @Bean
    public CircuitBreaker p2aCircuitBreaker(
            @Value("${app.p2a.resilience.cb.sliding-window-size:10}") int slidingWindowSize,
            @Value("${app.p2a.resilience.cb.minimum-number-of-calls:5}") int minimumNumberOfCalls,
            @Value("${app.p2a.resilience.cb.failure-rate-threshold:50.0}") float failureRateThreshold,
            @Value("${app.p2a.resilience.cb.wait-duration-in-open-state:15s}") Duration waitDurationInOpenState) {

        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(slidingWindowSize)
                .minimumNumberOfCalls(minimumNumberOfCalls)
                .failureRateThreshold(failureRateThreshold)
                .waitDurationInOpenState(waitDurationInOpenState)
                .permittedNumberOfCallsInHalfOpenState(2)
                .ignoreExceptions(NonRetryablePayoutException.class)
                .build();

        return CircuitBreakerRegistry.of(config).circuitBreaker("p2aGateway");
    }

    @Bean
    public Retry p2aRetry(
            @Value("${app.p2a.resilience.retry.max-attempts:2}") int maxAttempts,
            @Value("${app.p2a.resilience.retry.wait-duration:300ms}") Duration waitDuration) {

        RetryConfig config = RetryConfig.custom()
                .maxAttempts(maxAttempts) // 2 tentativas no total: 1 original + 1 retry
                .intervalFunction(IntervalFunction.ofRandomized(waitDuration, 0.2)) // 300ms + jitter
                .retryExceptions(ResourceAccessException.class, HttpServerErrorException.class)
                .ignoreExceptions(NonRetryablePayoutException.class)
                .build();

        return RetryRegistry.of(config).retry("p2aGateway");
    }
}
