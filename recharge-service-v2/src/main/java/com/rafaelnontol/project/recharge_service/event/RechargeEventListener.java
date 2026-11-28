package com.rafaelnontol.project.recharge_service.event;

import com.rafaelnontol.project.recharge_service.kafka.RechargeProducer;
import com.rafaelnontol.project.recharge_service.producer.message.RechargeMessageProducer;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

@Component
public class RechargeEventListener {

    private final RechargeProducer producer;
    private final RechargeMessageProducer messageProducer;

    public RechargeEventListener(RechargeProducer producer, RechargeMessageProducer messageProducer) {
        this.producer = producer;
        this.messageProducer = messageProducer;
    }

    @Async
    @EventListener
    public void onV1(RechargeEvents.V1Requested e) {
        var r = e.recharge();
        messageProducer.publish("V1", r.eventId(), r, () -> producer.enviarV1(r));
    }

    @Async
    @EventListener
    public void onV2(RechargeEvents.V2Requested e) {
        var r = e.recharge();
        messageProducer.publish("V2", r.eventId(), r, () -> producer.enviarV2(r));
    }

}
