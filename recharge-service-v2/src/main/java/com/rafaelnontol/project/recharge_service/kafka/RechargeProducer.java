package com.rafaelnontol.project.recharge_service.kafka;
import java.io.IOException;

import com.rafaelnontol.project.recharge_service.dto.RechargeV1;
import com.rafaelnontol.project.recharge_service.dto.RechargeV2;
import org.springframework.stereotype.Service;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.core.KafkaTemplate;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@Service
public class RechargeProducer {

    private final Schema v1,v2;

    private final KafkaTemplate<String, GenericRecord> template;

    private final String topic;

    public RechargeProducer(
            KafkaTemplate<String, GenericRecord> template,
            @Value("${app.topic}") String topic) throws IOException {

        this.template=template;
        this.topic=topic;

        try(var in = new ClassPathResource("avro/recharge-v1.avsc").getInputStream()) {
            v1 = new Schema.Parser().parse(in);
        }

        try(var in=new ClassPathResource("avro/recharge-v2.avsc").getInputStream()) {
            v2 = new Schema.Parser().parse(in);
        }

    }

    public CompletableFuture<Map<String,Object>> enviarV1(RechargeV1 rechargeV1) {

        GenericRecord recharge = new GenericData.Record(v1);

        recharge.put("eventId", rechargeV1.eventId());
        recharge.put("correlationId", rechargeV1.correlationId());
        recharge.put("occurredAt", rechargeV1.occurredAt());
        recharge.put("rechargeId", rechargeV1.rechargeId());
        recharge.put("cardId", rechargeV1.cardId());
        recharge.put("customerId", rechargeV1.customerId());
        recharge.put("customerMail", rechargeV1.customerMail());
        recharge.put("amount", rechargeV1.amount());
        recharge.put("currency", rechargeV1.currency());
        recharge.put("payment", rechargeV1.payment().name());
        recharge.put("source", rechargeV1.source());

        return template.send(topic, rechargeV1.eventId(), recharge)
                .thenApply(result -> Map.<String, Object>of(
                        "topic",result.getRecordMetadata().topic(),
                        "partition", result.getRecordMetadata().partition(),
                        "offset", result.getRecordMetadata().offset(),
                        "contrato","V1"));
    }

    public CompletableFuture<Map<String,Object>> enviarV2(RechargeV2 rechargeV2) {

        GenericRecord recharge = new GenericData.Record(v2);

        recharge.put("eventId", rechargeV2.eventId());
        recharge.put("correlationId", rechargeV2.correlationId());
        recharge.put("occurredAt", rechargeV2.occurredAt());
        recharge.put("rechargeId", rechargeV2.rechargeId());
        recharge.put("cardId", rechargeV2.cardId());
        recharge.put("customerId", rechargeV2.customerId());
        recharge.put("customerMail", rechargeV2.customerMail());
        recharge.put("amount", rechargeV2.amount());
        recharge.put("currency", rechargeV2.currency());
        recharge.put("payment", rechargeV2.payment().name());
        recharge.put("source", rechargeV2.source());

        GenericRecord paymentInfo = null;
        if (rechargeV2.paymentInfo() != null) {
            Schema paymentInfoSchema = v2.getField("paymentInfo").schema().getTypes().get(1);
            Schema providerSchema    = paymentInfoSchema.getField("provider").schema();

            var p = rechargeV2.paymentInfo();
            paymentInfo = new GenericData.Record(paymentInfoSchema);
            paymentInfo.put("provider", new GenericData.EnumSymbol(providerSchema, p.provider().name()));
            paymentInfo.put("providerTransactionId", p.providerTransactionId());
            paymentInfo.put("confirmedAt", p.confirmedAt());
        }
        recharge.put("paymentInfo", paymentInfo);

        return template.send(topic, rechargeV2.eventId(), recharge)
                .thenApply(result -> Map.<String, Object>of(
                        "topic", result.getRecordMetadata().topic(),
                        "partition", result.getRecordMetadata().partition(),
                        "offset", result.getRecordMetadata().offset(),
                        "contrato", "V2"));

    }

}