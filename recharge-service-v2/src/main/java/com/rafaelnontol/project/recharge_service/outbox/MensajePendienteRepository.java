package com.rafaelnontol.project.recharge_service.outbox;

import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface MensajePendienteRepository extends JpaRepository<MensajePendienteEntity, Long> {

    List<MensajePendienteEntity> findByEstadoOrderByIdAsc(EstadoMensaje estado, Limit limit);
}
