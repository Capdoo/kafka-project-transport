package com.rafaelnontol.project.recharge_service.errores;

import com.rafaelnontol.project.recharge_service.message.LogError;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Guarda los eventos erróneos en MySQL (tbl_log_error).
 * Si MySQL no está disponible solo se registra en el log: nunca rompe el flujo de recarga.
 */
@Repository
public class LogErrorRepository {

    private static final Logger log = LoggerFactory.getLogger(LogErrorRepository.class);
    private static final int MAX_ERROR_LENGTH = 1000;

    private static final String DDL = """
            CREATE TABLE IF NOT EXISTS tbl_log_error (
                log_error_id  BIGINT AUTO_INCREMENT PRIMARY KEY,
                topic         VARCHAR(255)  NOT NULL,
                message_key   VARCHAR(255),
                contrato      VARCHAR(5)    NOT NULL,
                tipo_error    VARCHAR(255),
                error         VARCHAR(1000),
                reintentable  BOOLEAN       NOT NULL,
                payload       LONGTEXT,
                fecha_hora    DATETIME(6)   NOT NULL,
                INDEX idx_log_error_fecha (fecha_hora),
                INDEX idx_log_error_key (message_key)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """;

    private static final String INSERT = """
            INSERT INTO tbl_log_error
                (topic, message_key, contrato, tipo_error, error, reintentable, payload, fecha_hora)
            VALUES
                (:topic, :key, :contrato, :tipoError, :error, :reintentable, :payload, :fechaHora)
            """;

    private final JdbcClient jdbcClient;

    public LogErrorRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void crearTablaSiNoExiste() {
        try {
            jdbcClient.sql(DDL).update();
            log.info("tbl_log_error lista en MySQL");
        } catch (RuntimeException ex) {
            log.warn("No se pudo crear/verificar tbl_log_error en MySQL: {}", ex.getMessage());
        }
    }

    public void guardar(LogError logError, String payload) {
        try {
            jdbcClient.sql(INSERT)
                    .param("topic", logError.topic())
                    .param("key", logError.key())
                    .param("contrato", logError.contrato())
                    .param("tipoError", logError.tipoError())
                    .param("error", truncar(logError.error()))
                    .param("reintentable", logError.reintentable())
                    .param("payload", payload)
                    .param("fechaHora", logError.fechaHora())
                    .update();
        } catch (RuntimeException ex) {
            log.error("NO se pudo guardar el evento erróneo en MySQL. key={}, contrato={}: {}",
                    logError.key(), logError.contrato(), ex.getMessage());
        }
    }

    private static String truncar(String error) {
        if (error == null) {
            return null;
        }
        return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    }
}
