package com.rafaelnontol.project.recharge_service.outbox;

import com.rafaelnontol.project.recharge_service.dto.RechargeV1;
import com.rafaelnontol.project.recharge_service.dto.RechargeV2;
import com.rafaelnontol.project.recharge_service.kafka.RechargeProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Limit;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class ReenvioPendientesJob {

    private static final Logger log = LoggerFactory.getLogger(ReenvioPendientesJob.class);
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final MensajePendienteRepository repository;
    private final RechargeProducer producer;
    private final ObjectMapper objectMapper;

    @Value("${app.reenvio.max-intentos:15}")
    private int maxIntentos;

    @Value("${app.reenvio.lote:50}")
    private int lote;

    @Value("${app.reenvio.backoff-base-ms:30000}")
    private long backoffBaseMs;

    @Value("${app.reenvio.backoff-max-ms:300000}")
    private long backoffMaxMs;

    public ReenvioPendientesJob(MensajePendienteRepository repository,
                                RechargeProducer producer,
                                ObjectMapper objectMapper) {
        this.repository = repository;
        this.producer = producer;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelayString = "${app.reenvio.fixed-delay-ms:30000}")
    public void reenviar() {
        List<MensajePendienteEntity> pendientes =
                repository.findByEstadoOrderByIdAsc(EstadoMensaje.PENDIENTE, Limit.of(lote));

        LocalDateTime ahora = LocalDateTime.now();
        List<MensajePendienteEntity> listos = pendientes.stream()
                .filter(p -> !ahora.isBefore(proximoIntento(p)))
                .toList();

        if (listos.isEmpty()) {
            return;
        }
        log.info("Reenviando {} mensajes pendientes", listos.size());

        for (MensajePendienteEntity pendiente : listos) {
            try {
                enviar(pendiente).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                pendiente.setEstado(EstadoMensaje.ENVIADO);
                log.info("Mensaje pendiente reenviado. id={}, key={}, contrato={}",
                        pendiente.getId(), pendiente.getMessageKey(), pendiente.getContrato());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException ex) {
                pendiente.setIntentos(pendiente.getIntentos() + 1);
                pendiente.setError(MensajePendienteService.truncar(causaRaiz(ex)));
                if (pendiente.getIntentos() >= maxIntentos) {
                    pendiente.setEstado(EstadoMensaje.DESCARTADO);
                    log.error("Mensaje pendiente DESCARTADO tras {} intentos. id={}",
                            pendiente.getIntentos(), pendiente.getId());
                } else {
                    log.warn("Reenvío fallido. id={}, intento={}/{}, próximo en {} s",
                            pendiente.getId(), pendiente.getIntentos(), maxIntentos,
                            espera(pendiente.getIntentos()).toSeconds());
                }
            } finally {
                pendiente.setFechaActualizacion(LocalDateTime.now());
                repository.save(pendiente);
            }
        }
    }

    private CompletableFuture<Map<String, Object>> enviar(MensajePendienteEntity p) {
        return switch (p.getContrato()) {
            case "V1" -> producer.enviarV1(objectMapper.readValue(p.getPayload(), RechargeV1.class));
            case "V2" -> producer.enviarV2(objectMapper.readValue(p.getPayload(), RechargeV2.class));
            default -> throw new IllegalStateException("Contrato desconocido: " + p.getContrato());
        };
    }

    private LocalDateTime proximoIntento(MensajePendienteEntity p) {
        if (p.getIntentos() == 0 || p.getFechaActualizacion() == null) {
            return p.getFechaCreacion();
        }
        return p.getFechaActualizacion().plus(espera(p.getIntentos()));
    }

    private Duration espera(int intentos) {
        long factor = 1L << Math.min(intentos - 1, 20);
        return Duration.ofMillis(Math.min(backoffBaseMs * factor, backoffMaxMs));
    }

    private static String causaRaiz(Throwable ex) {
        Throwable actual = ex;
        while (actual.getCause() != null && actual.getCause() != actual) {
            actual = actual.getCause();
        }
        return actual.getClass().getSimpleName() + ": " + actual.getMessage();
    }
}
