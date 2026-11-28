package com.rafaelnontol.project.recharge_validator_service.kafka;

import org.springframework.stereotype.Component;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;

@Component
public class RechargeConsumer {

    private static final Logger log=LoggerFactory.getLogger(RechargeConsumer.class);

    @KafkaListener(topics="${app.topic}")
    public void recibir(ConsumerRecord<String, GenericRecord> record) {
        GenericRecord recharge=record.value();

        if(recharge==null) {
            log.info("Tombstone key={}",record.key());
            return;
        }

        boolean paymentInfo = recharge.getSchema().getField("paymentInfo")!=null;

        log.info("Recharge Consumer={} key={} " +
                        "eventId={} " +
                        "correlationId={} " +
                        "occurredAt={} " +
                        "rechargeId={} " +
                        "cardId={}" +
                        "customerId={}" +
                        "amount={}" +
                        "currency={}" +
                        "payment={}" +
                        "source={}" +
                        "paymentInfo={}" +
                        "partition={} " +
                        "offset={}",
                (paymentInfo?"V2":"V1"),
                record.key(),
                recharge.get("eventId"),
                recharge.get("correlationId"),
                recharge.get("occurredAt"),
                recharge.get("rechargeId"),
                recharge.get("cardId"),
                recharge.get("customerId"),
                recharge.get("amount"),
                recharge.get("currency"),
                recharge.get("payment"),
                recharge.get("source"),
                paymentInfo?recharge.get("paymentInfo"):"Sin asignar (fallback Java)",
                record.partition(),
                record.offset());
    }

}