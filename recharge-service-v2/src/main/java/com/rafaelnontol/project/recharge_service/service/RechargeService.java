package com.rafaelnontol.project.recharge_service.service;
import com.rafaelnontol.project.recharge_service.dto.RechargeV1;
import com.rafaelnontol.project.recharge_service.dto.RechargeV2;
import org.springframework.context.ApplicationEventPublisher;
import com.rafaelnontol.project.recharge_service.event.RechargeEvents;
import org.springframework.stereotype.Service;

@Service
public class RechargeService {

    private final ApplicationEventPublisher publisher;

    public RechargeService(ApplicationEventPublisher publisher) {
        this.publisher = publisher;
    }

    public void registrarV1(RechargeV1 r) {
        publisher.publishEvent(new RechargeEvents.V1Requested(r));
    }

    public void registrarV2(RechargeV2 r) {
        publisher.publishEvent(new RechargeEvents.V2Requested(r));
    }

}