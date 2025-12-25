package com.example.rabbitmq.producer.config;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuración de RabbitMQ para el Producer.
 *
 * Fase 5: Incluye Topic Exchange para routing avanzado.
 *
 * El producer declara:
 * - Cola principal (compatibilidad con fases anteriores)
 * - Topic Exchange para eventos con routing keys
 */
@Configuration
public class RabbitConfig {

    // ==================== EXCHANGE (Fase 5) ====================

    /**
     * Topic Exchange para eventos de tareas.
     *
     * Permite routing basado en patrones:
     * - tarea.creada → va a colas con binding tarea.* o tarea.#
     * - tarea.completada → va a colas con binding tarea.completada, tarea.*, o tarea.#
     */
    @Bean
    public TopicExchange tareaEventsExchange() {
        return new TopicExchange(RabbitConstants.TAREAS_EVENTS_EXCHANGE);
    }

    // ==================== COLAS ====================

    /**
     * Cola principal (compatibilidad con fases anteriores).
     */
    @Bean
    public Queue tareasQueue() {
        return QueueBuilder.durable(RabbitConstants.TAREAS_QUEUE)
                .withArgument("x-dead-letter-exchange", RabbitConstants.TAREAS_DLX)
                .withArgument("x-dead-letter-routing-key", RabbitConstants.TAREAS_DLQ)
                .build();
    }

    // ==================== CONVERSIÓN JSON ====================

    /**
     * Conversor JSON para serializar mensajes.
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
