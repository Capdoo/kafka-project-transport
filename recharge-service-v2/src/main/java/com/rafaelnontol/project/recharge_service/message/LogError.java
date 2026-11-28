package com.rafaelnontol.project.recharge_service.message;

import java.time.LocalDateTime;

public record LogError(
        String topic,
        String key,
        String contrato,
        String tipoError,
        String error,
        boolean reintentable,
        LocalDateTime fechaHora
) { }
