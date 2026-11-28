package com.rafaelnontol.project.recharge_service.producer.message;

import com.rafaelnontol.project.recharge_service.errores.LogErrorRepository;
import com.rafaelnontol.project.recharge_service.message.LogError;
import com.rafaelnontol.project.recharge_service.outbox.MensajePendienteService;
import com.rafaelnontol.project.recharge_service.producer.error.RechargeErrorProducer;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

import static com.rafaelnontol.project.recharge_service.config.KafkaProducerConfig.KAFKA_CALLBACK_EXECUTOR;

@Component
public class RechargeMessageProducer {

    private static final Logger log = LoggerFactory.getLogger(RechargeMessageProducer.class);

    private final RechargeErrorProducer errorProducer;
    private final MensajePendienteService mensajePendienteService;
    private final LogErrorRepository logErrorRepository;
    private final ObjectMapper objectMapper;
    private final Executor callbackExecutor;
    private final String topic;

    public RechargeMessageProducer(RechargeErrorProducer errorProducer,
                                   MensajePendienteService mensajePendienteService,
                                   LogErrorRepository logErrorRepository,
                                   ObjectMapper objectMapper,
                                   @Qualifier(KAFKA_CALLBACK_EXECUTOR) Executor callbackExecutor,
                                   @Value("${app.topic}") String topic) {
        this.errorProducer = errorProducer;
        this.mensajePendienteService = mensajePendienteService;
        this.logErrorRepository = logErrorRepository;
        this.objectMapper = objectMapper;
        this.callbackExecutor = callbackExecutor;
        this.topic = topic;
    }

    /**
     * @param contrato
     * @param key
     * @param dto
     * @param envio
     */
    public void publish(String contrato, String key, Object dto,
                        Supplier<CompletableFuture<Map<String, Object>>> envio) {
        try {
            envio.get().whenCompleteAsync((result, ex) -> {
                if (ex != null) {
                    handleFailure(contrato, key, dto, ex);
                    return;
                }
                log.info("Mensaje publicado con éxito {} key={} {}", contrato, key, result);
            }, callbackExecutor);
        } catch (RuntimeException ex) {
            handleFailure(contrato, key, dto, ex);
        }
    }

    private void handleFailure(String contrato, String key, Object dto, Throwable ex) {
        Throwable cause = rootKafkaCause(ex);
        boolean reintentable = cause instanceof RetriableException;

        log.error("Error de publicación en topic {} {} key={} reintentable={} -> {}: {}",
                topic, contrato, key, reintentable, cause.getClass().getSimpleName(), cause.getMessage());

        String payload = null;
        try {
            payload = objectMapper.writeValueAsString(dto);
            mensajePendienteService.registrar(topic, key, contrato, payload,
                    cause.getClass().getName() + ": " + cause.getMessage(), reintentable);
        } catch (RuntimeException dbEx) {
            log.error("NO se pudo respaldar el mensaje. key={}, payload={}", key, dto, dbEx);
        }

        LogError logError = new LogError(topic, key, contrato, cause.getClass().getName(),
                cause.getMessage(), reintentable, LocalDateTime.now());

        logErrorRepository.guardar(logError, payload);
        errorProducer.publish(logError);
    }

    private Throwable rootKafkaCause(Throwable ex) {
        Throwable current = ex;
        while (current != null) {
            if (current instanceof org.apache.kafka.common.KafkaException
                    && !(current instanceof org.springframework.kafka.KafkaException)) {
                return current;
            }
            current = current.getCause();
        }
        return ex;
    }
}