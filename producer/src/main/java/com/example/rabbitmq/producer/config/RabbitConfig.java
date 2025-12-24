package com.example.rabbitmq.producer.config;

import com.example.rabbitmq.common.config.RabbitConstants;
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
 * Configuración de RabbitMQ para el Producer.
 *
 * El producer solo necesita:
 * - Declarar la cola (para que exista cuando envíe mensajes)
 * - Configurar el conversor JSON
 * - Configurar el RabbitTemplate
 *
 * No necesita configuración de retry ni DLQ (eso es responsabilidad del consumer).
 */
@Configuration
public class RabbitConfig {

    /**
     * Declara la cola principal.
     * El producer la declara para asegurar que existe antes de enviar mensajes.
     *
     * Nota: En producción, las colas suelen declararse en infraestructura
     * o por el consumer. Aquí la declaramos para que el producer pueda
     * arrancar independientemente.
     */
    @Bean
    public Queue tareasQueue() {
        return QueueBuilder.durable(RabbitConstants.TAREAS_QUEUE)
                .withArgument("x-dead-letter-exchange", RabbitConstants.TAREAS_DLX)
                .withArgument("x-dead-letter-routing-key", RabbitConstants.TAREAS_DLQ)
                .build();
    }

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
