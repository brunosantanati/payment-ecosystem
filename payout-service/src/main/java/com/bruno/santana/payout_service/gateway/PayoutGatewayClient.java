package com.bruno.santana.payout_service.gateway;

import com.bruno.santana.payout_service.messaging.sqs.PayoutCommandMessage;

public interface PayoutGatewayClient {
    void sendToP2a(PayoutCommandMessage command);
}