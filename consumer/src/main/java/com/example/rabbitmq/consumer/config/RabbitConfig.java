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
import org.springframework.amqp.core.TopicExchange;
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
 * Configuración de RabbitMQ para el Consumer.
 *
 * Fase 5: Incluye Topic Exchange y colas especializadas.
 *
 * El consumer es responsable de:
 * - Declarar la cola principal con DLX configurado
 * - Declarar la DLQ y el Dead Letter Exchange
 * - Declarar Topic Exchange y colas especializadas con bindings
 * - Configurar Spring Retry con exponential backoff
 *
 * Flujo de errores:
 * [Cola Principal] → fallo → [Retry 3x con backoff] → fallo final → [DLQ]
 *
 * Flujo de eventos (Topic Exchange):
 * [Producer/Consumer] → tareas.events.exchange → routing por key:
 *   - tarea.* → notificaciones.queue
 *   - tarea.# → audit.queue
 *   - tarea.completada, tarea.fallida → metricas.queue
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

    // ==================== EXCHANGES ====================

    /**
     * Topic Exchange para eventos de tareas (Fase 5).
     */
    @Bean
    public TopicExchange tareaEventsExchange() {
        return new TopicExchange(RabbitConstants.TAREAS_EVENTS_EXCHANGE);
    }

    /**
     * Dead Letter Exchange - enruta mensajes fallidos a la DLQ.
     */
    @Bean
    public DirectExchange dlxExchange() {
        return new DirectExchange(RabbitConstants.TAREAS_DLX);
    }

    // ==================== COLAS PRINCIPALES ====================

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

    // ==================== COLAS ESPECIALIZADAS (Fase 5) ====================

    /**
     * Cola de notificaciones - recibe TODOS los eventos de tareas.
     * Binding: tarea.* (cualquier evento de tarea de un nivel)
     */
    @Bean
    public Queue notificacionesQueue() {
        return QueueBuilder.durable(RabbitConstants.NOTIFICACIONES_QUEUE).build();
    }

    /**
     * Cola de auditoría - recibe TODOS los eventos para logging completo.
     * Binding: tarea.# (cualquier evento de tarea, cualquier profundidad)
     */
    @Bean
    public Queue auditQueue() {
        return QueueBuilder.durable(RabbitConstants.AUDIT_QUEUE).build();
    }

    /**
     * Cola de métricas - solo eventos de finalización.
     * Bindings: tarea.completada, tarea.fallida
     */
    @Bean
    public Queue metricasQueue() {
        return QueueBuilder.durable(RabbitConstants.METRICAS_QUEUE).build();
    }

    // ==================== BINDINGS ====================

    /**
     * Binding DLX → DLQ.
     */
    @Bean
    public Binding dlqBinding(Queue dlqQueue, DirectExchange dlxExchange) {
        return BindingBuilder
                .bind(dlqQueue)
                .to(dlxExchange)
                .with(RabbitConstants.TAREAS_DLQ);
    }

    /**
     * Binding: notificaciones.queue recibe tarea.* (todos los eventos de un nivel).
     */
    @Bean
    public Binding notificacionesBinding(Queue notificacionesQueue, TopicExchange tareaEventsExchange) {
        return BindingBuilder
                .bind(notificacionesQueue)
                .to(tareaEventsExchange)
                .with(RabbitConstants.PATTERN_TODAS_TAREAS);
    }

    /**
     * Binding: audit.queue recibe tarea.# (todos los eventos, cualquier profundidad).
     */
    @Bean
    public Binding auditBinding(Queue auditQueue, TopicExchange tareaEventsExchange) {
        return BindingBuilder
                .bind(auditQueue)
                .to(tareaEventsExchange)
                .with(RabbitConstants.PATTERN_AUDIT_TODO);
    }

    /**
     * Binding: metricas.queue recibe tarea.completada.
     */
    @Bean
    public Binding metricasCompletadaBinding(Queue metricasQueue, TopicExchange tareaEventsExchange) {
        return BindingBuilder
                .bind(metricasQueue)
                .to(tareaEventsExchange)
                .with(RabbitConstants.RK_TAREA_COMPLETADA);
    }

    /**
     * Binding: metricas.queue recibe tarea.fallida.
     */
    @Bean
    public Binding metricasFallidaBinding(Queue metricasQueue, TopicExchange tareaEventsExchange) {
        return BindingBuilder
                .bind(metricasQueue)
                .to(tareaEventsExchange)
                .with(RabbitConstants.RK_TAREA_FALLIDA);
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

    /**
     * RabbitTemplate para publicar eventos desde el consumer.
     */
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         Jackson2JsonMessageConverter converter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(converter);
        return template;
    }
}
