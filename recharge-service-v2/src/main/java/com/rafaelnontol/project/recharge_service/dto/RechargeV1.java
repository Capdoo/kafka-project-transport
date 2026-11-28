package com.rafaelnontol.project.recharge_service.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public record RechargeV1(
        @NotBlank String eventId,
        @NotBlank String correlationId,
        @NotNull  Long occurredAt,
        @NotBlank String rechargeId,
        @NotBlank String cardId,
        @NotBlank String customerId,
        @NotBlank String customerMail,
        @NotNull @Positive Long amount,
        String currency,
        @NotNull PaymentProvider payment,
        String source
) {
    public RechargeV1 {
        if (currency == null || currency.isBlank()) currency = "PEN";
        if (source == null || source.isBlank()) source = "recharge-service";
    }

    public enum PaymentProvider {
        YAPE,
        PLIN
    }
}
