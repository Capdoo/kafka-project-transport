package com.rafaelnontol.project.recharge_service.producer.error;

import com.rafaelnontol.project.recharge_service.message.LogError;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;

@Component
public class RechargeErrorProducer {

    private static final Logger log = LoggerFactory.getLogger(RechargeErrorProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topicLogError;

    @SuppressWarnings("unchecked")
    public RechargeErrorProducer(ProducerFactory<?, ?> producerFactory,
                                 ObjectMapper objectMapper,
                                 @Value("${app.topic.log-error}") String topicLogError) {
        this.kafkaTemplate = new KafkaTemplate<>((ProducerFactory<String, String>) producerFactory,
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
        this.objectMapper = objectMapper;
        this.topicLogError = topicLogError;
    }

    public void publish(LogError logError) {
        try {
            String json = objectMapper.writeValueAsString(logError);
            kafkaTemplate.send(topicLogError, logError.key(), json)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("No se pudo publicar en {}: {}", topicLogError, ex.getMessage());
                        }
                    });
        } catch (JacksonException | org.apache.kafka.common.KafkaException ex) {
            log.error("No se pudo publicar el log de error: {}", ex.getMessage(), ex);
        }
    }
}
