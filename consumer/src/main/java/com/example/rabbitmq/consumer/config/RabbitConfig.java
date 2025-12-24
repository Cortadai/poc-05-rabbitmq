package com.example.rabbitmq.consumer.config;

import com.example.rabbitmq.common.config.RabbitConstants;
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
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

/**
 * Configuración de RabbitMQ para el Consumer.
 *
 * El consumer es responsable de:
 * - Declarar la cola principal con DLX configurado
 * - Declarar la DLQ y el Dead Letter Exchange
 * - Configurar Spring Retry con exponential backoff
 *
 * Flujo de errores:
 * [Cola Principal] → fallo → [Retry 3x con backoff] → fallo final → [DLQ]
 */
@Configuration
public class RabbitConfig {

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
        return QueueBuilder.durable(RabbitConstants.TAREAS_QUEUE)
                .withArgument("x-dead-letter-exchange", RabbitConstants.TAREAS_DLX)
                .withArgument("x-dead-letter-routing-key", RabbitConstants.TAREAS_DLQ)
                .build();
    }

    /**
     * Dead Letter Queue - donde van los mensajes que fallan tras N reintentos.
     */
    @Bean
    public Queue dlqQueue() {
        return QueueBuilder.durable(RabbitConstants.TAREAS_DLQ).build();
    }

    // ==================== EXCHANGE ====================

    /**
     * Dead Letter Exchange - enruta mensajes fallidos a la DLQ.
     */
    @Bean
    public DirectExchange dlxExchange() {
        return new DirectExchange(RabbitConstants.TAREAS_DLX);
    }

    /**
     * Binding entre DLX y DLQ.
     */
    @Bean
    public Binding dlqBinding(Queue dlqQueue, DirectExchange dlxExchange) {
        return BindingBuilder
                .bind(dlqQueue)
                .to(dlxExchange)
                .with(RabbitConstants.TAREAS_DLQ);
    }

    // ==================== RETRY ====================

    /**
     * RetryTemplate con exponential backoff.
     */
    @Bean
    public RetryTemplate retryTemplate() {
        RetryTemplate template = new RetryTemplate();

        SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy();
        retryPolicy.setMaxAttempts(maxAttempts);
        template.setRetryPolicy(retryPolicy);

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
     */
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            Jackson2JsonMessageConverter messageConverter,
            RetryTemplate retryTemplate) {

        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);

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
     * Conversor JSON para deserializar mensajes.
     */
    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return new Jackson2JsonMessageConverter(mapper);
    }
}
