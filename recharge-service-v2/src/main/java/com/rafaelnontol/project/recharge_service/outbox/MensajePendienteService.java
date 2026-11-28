package com.rafaelnontol.project.recharge_service.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
public class MensajePendienteService {

    private static final Logger log = LoggerFactory.getLogger(MensajePendienteService.class);
    private static final int MAX_ERROR_LENGTH = 1000;

    private final MensajePendienteRepository repository;

    public MensajePendienteService(MensajePendienteRepository repository) {
        this.repository = repository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void registrar(String topic, String key, String contrato, String payload,
                          String error, boolean reintentable) {
        MensajePendienteEntity entity = new MensajePendienteEntity();
        entity.setTopic(topic);
        entity.setMessageKey(key);
        entity.setContrato(contrato);
        entity.setPayload(payload);
        entity.setError(truncar(error));
        entity.setEstado(reintentable ? EstadoMensaje.PENDIENTE : EstadoMensaje.DESCARTADO);
        entity.setIntentos(0);
        entity.setFechaCreacion(LocalDateTime.now());
        repository.save(entity);

        log.warn("Mensaje guardado en tbl_mensaje_pendiente. id={}, key={}, contrato={}, estado={}",
                entity.getId(), key, contrato, entity.getEstado());
    }

    static String truncar(String error) {
        if (error == null) {
            return null;
        }
        return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    }
}
