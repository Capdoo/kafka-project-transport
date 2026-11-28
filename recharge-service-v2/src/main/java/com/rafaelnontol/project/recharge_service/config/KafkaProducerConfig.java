package com.rafaelnontol.project.recharge_service.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

@Configuration
public class KafkaProducerConfig {

    public static final String KAFKA_CALLBACK_EXECUTOR = "kafkaCallbackExecutor";

    @Bean(name = KAFKA_CALLBACK_EXECUTOR)
    ThreadPoolTaskExecutor kafkaCallbackExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(4);
        executor.setQueueCapacity(10_000);
        executor.setThreadNamePrefix("kafka-cb-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        executor.initialize();
        return executor;
    }
}
