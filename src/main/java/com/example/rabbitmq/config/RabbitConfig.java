package com.example.rabbitmq.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuración de RabbitMQ para la Fase 1.
 * Define la cola principal y el conversor JSON para mensajes.
 */
@Configuration
public class RabbitConfig {

    public static final String TAREAS_QUEUE = "tareas.queue";

    /**
     * Cola principal para tareas.
     * Durable = sobrevive a reinicios de RabbitMQ.
     */
    @Bean
    public Queue tareasQueue() {
        return QueueBuilder.durable(TAREAS_QUEUE).build();
    }

    /**
     * Conversor JSON para serializar/deserializar mensajes.
     * Usa Jackson con soporte para tipos de Java 8 (Instant, LocalDateTime, etc.)
     */
    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return new Jackson2JsonMessageConverter(mapper);
    }

    /**
     * Template configurado con el conversor JSON.
     */
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         Jackson2JsonMessageConverter converter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(converter);
        return template;
    }
}
