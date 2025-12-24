package com.example.rabbitmq.integration;

import com.example.rabbitmq.config.RabbitConfig;
import com.example.rabbitmq.dto.Tarea;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Tests de integración para verificar el flujo de Retry y Dead Letter Queue.
 *
 * Estos tests configuran 100% de fallos para forzar que los mensajes
 * vayan a la DLQ tras agotar los reintentos.
 */
class RetryAndDlqIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    /**
     * Configura 100% de fallos y retry rápido para tests.
     */
    @DynamicPropertySource
    static void configureFailureRate(DynamicPropertyRegistry registry) {
        // 100% de fallos para forzar que todo vaya a DLQ
        registry.add("app.simulate-failure-rate", () -> "100");
        // Retry rápido para que los tests no tarden
        registry.add("rabbitmq.retry.max-attempts", () -> "3");
        registry.add("rabbitmq.retry.initial-interval", () -> "100");
        registry.add("rabbitmq.retry.multiplier", () -> "1.5");
        registry.add("rabbitmq.retry.max-interval", () -> "500");
    }

    @Test
    @DisplayName("Mensaje que falla repetidamente debería ir a la DLQ")
    void messageShouldGoToDlqAfterMaxRetries() {
        // Given - Una tarea que siempre fallará (100% failure rate)
        Tarea tarea = Tarea.crear("Tarea que fallará");

        // When - Enviamos directamente a la cola (bypass del controller)
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea);

        // Then - Después de los reintentos, el mensaje debe estar en la DLQ
        await()
            .atMost(30, TimeUnit.SECONDS)
            .pollInterval(500, TimeUnit.MILLISECONDS)
            .untilAsserted(() -> {
                Message dlqMessage = rabbitTemplate.receive(RabbitConfig.TAREAS_DLQ, 1000);
                assertThat(dlqMessage).isNotNull();
                assertThat(new String(dlqMessage.getBody())).contains(tarea.id());
            });
    }

    @Test
    @DisplayName("La DLQ debe contener información de x-death headers")
    void dlqMessageShouldContainDeathHeaders() {
        // Given
        Tarea tarea = Tarea.crear("Tarea para verificar headers");

        // When
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea);

        // Then
        await()
            .atMost(30, TimeUnit.SECONDS)
            .pollInterval(500, TimeUnit.MILLISECONDS)
            .untilAsserted(() -> {
                Message dlqMessage = rabbitTemplate.receive(RabbitConfig.TAREAS_DLQ, 1000);
                assertThat(dlqMessage).isNotNull();

                // Verificar que tiene headers de "muerte"
                var headers = dlqMessage.getMessageProperties().getHeaders();
                assertThat(headers).containsKey("x-death");
            });
    }

    @Test
    @DisplayName("Múltiples mensajes fallidos deben acumularse en la DLQ")
    void multipleFailedMessagesShouldAccumulateInDlq() {
        // Given - Varios mensajes que fallarán
        Tarea tarea1 = Tarea.crear("Tarea fallida 1");
        Tarea tarea2 = Tarea.crear("Tarea fallida 2");
        Tarea tarea3 = Tarea.crear("Tarea fallida 3");

        // When - Enviamos todos
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea1);
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea2);
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea3);

        // Then - Todos deben llegar a la DLQ
        await()
            .atMost(60, TimeUnit.SECONDS)
            .pollInterval(1, TimeUnit.SECONDS)
            .untilAsserted(() -> {
                // Recibimos los 3 mensajes de la DLQ
                Message msg1 = rabbitTemplate.receive(RabbitConfig.TAREAS_DLQ, 1000);
                Message msg2 = rabbitTemplate.receive(RabbitConfig.TAREAS_DLQ, 1000);
                Message msg3 = rabbitTemplate.receive(RabbitConfig.TAREAS_DLQ, 1000);

                assertThat(msg1).isNotNull();
                assertThat(msg2).isNotNull();
                assertThat(msg3).isNotNull();
            });
    }
}
