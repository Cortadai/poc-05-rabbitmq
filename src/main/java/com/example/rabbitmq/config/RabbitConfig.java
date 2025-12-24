package com.example.rabbitmq.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

/**
 * Configuración de RabbitMQ para la Fase 2.
 *
 * Incluye:
 * - Cola principal con Dead Letter Exchange configurado
 * - Dead Letter Queue (DLQ) para mensajes fallidos
 * - Spring Retry con exponential backoff
 *
 * Flujo de errores:
 * [Cola Principal] → fallo → [Retry 3x con backoff] → fallo final → [DLQ]
 */
@Configuration
public class RabbitConfig {

    // ==================== NOMBRES DE COLAS Y EXCHANGES ====================

    public static final String TAREAS_QUEUE = "tareas.queue";
    public static final String TAREAS_DLQ = "tareas.queue.dlq";
    public static final String TAREAS_DLX = "tareas.exchange.dlx";

    // ==================== CONFIGURACIÓN DE RETRY (externalizada) ====================

    @Value("${rabbitmq.retry.max-attempts:3}")
    private int maxAttempts;

    @Value("${rabbitmq.retry.initial-interval:1000}")
    private long initialInterval;

    @Value("${rabbitmq.retry.multiplier:2.0}")
    private double multiplier;

    @Value("${rabbitmq.retry.max-interval:10000}")
    private long maxInterval;

    // ==================== COLAS ====================

    /**
     * Cola principal para tareas.
     * Configurada con Dead Letter Exchange para mensajes que fallan.
     */
    @Bean
    public Queue tareasQueue() {
        return QueueBuilder.durable(TAREAS_QUEUE)
                .withArgument("x-dead-letter-exchange", TAREAS_DLX)
                .withArgument("x-dead-letter-routing-key", TAREAS_DLQ)
                .build();
    }

    /**
     * Dead Letter Queue - donde van los mensajes que fallan tras N reintentos.
     * "Cementerio" de mensajes para análisis posterior.
     */
    @Bean
    public Queue dlqQueue() {
        return QueueBuilder.durable(TAREAS_DLQ).build();
    }

    // ==================== EXCHANGE ====================

    /**
     * Dead Letter Exchange - enruta mensajes fallidos a la DLQ.
     */
    @Bean
    public DirectExchange dlxExchange() {
        return new DirectExchange(TAREAS_DLX);
    }

    /**
     * Binding entre DLX y DLQ.
     */
    @Bean
    public Binding dlqBinding(Queue dlqQueue, DirectExchange dlxExchange) {
        return BindingBuilder
                .bind(dlqQueue)
                .to(dlxExchange)
                .with(TAREAS_DLQ);
    }

    // ==================== RETRY ====================

    /**
     * RetryTemplate con exponential backoff.
     *
     * Ejemplo con valores por defecto:
     * - Intento 1: falla → espera 1s
     * - Intento 2: falla → espera 2s
     * - Intento 3: falla → espera 4s → DLQ
     */
    @Bean
    public RetryTemplate retryTemplate() {
        RetryTemplate template = new RetryTemplate();

        // Política de reintentos
        SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy();
        retryPolicy.setMaxAttempts(maxAttempts);
        template.setRetryPolicy(retryPolicy);

        // Política de backoff exponencial
        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(initialInterval);
        backOffPolicy.setMultiplier(multiplier);
        backOffPolicy.setMaxInterval(maxInterval);
        template.setBackOffPolicy(backOffPolicy);

        return template;
    }

    // ==================== LISTENER FACTORY ====================

    /**
     * Factory para listeners con retry integrado.
     * Cuando un mensaje falla tras todos los reintentos, se rechaza sin requeue
     * y RabbitMQ lo envía al DLX → DLQ.
     */
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            Jackson2JsonMessageConverter messageConverter,
            RetryTemplate retryTemplate) {

        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);

        // Configurar retry con recoverer que rechaza sin requeue
        factory.setAdviceChain(
            org.springframework.amqp.rabbit.config.RetryInterceptorBuilder
                .stateless()
                .retryOperations(retryTemplate)
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build()
        );

        return factory;
    }

    // ==================== CONVERSIÓN JSON ====================

    /**
     * Conversor JSON para serializar/deserializar mensajes.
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
