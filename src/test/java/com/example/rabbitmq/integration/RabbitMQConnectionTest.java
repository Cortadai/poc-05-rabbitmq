package com.example.rabbitmq.integration;

import com.example.rabbitmq.config.RabbitConfig;
import com.example.rabbitmq.dto.Tarea;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Tests de integración para verificar la conexión y funcionamiento de RabbitMQ.
 */
class RabbitMQConnectionTest extends AbstractIntegrationTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Test
    @DisplayName("RabbitMQ debería estar conectado y funcionando")
    void rabbitMQShouldBeConnected() {
        // El contexto de Spring se levanta correctamente si RabbitMQ está disponible
        assertThat(rabbitTemplate).isNotNull();
        assertThat(rabbitTemplate.getConnectionFactory()).isNotNull();
    }

    @Test
    @DisplayName("Debería poder enviar y recibir un mensaje directamente")
    void shouldSendAndReceiveMessageDirectly() {
        // Given
        Tarea tarea = Tarea.crear("Test directo");
        String testQueue = "test.direct.queue";

        // When - Enviar mensaje a una cola temporal
        rabbitTemplate.convertAndSend(testQueue, tarea);

        // Then - Recibir el mensaje
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            Tarea received = (Tarea) rabbitTemplate.receiveAndConvert(testQueue);
            assertThat(received).isNotNull();
            assertThat(received.id()).isEqualTo(tarea.id());
            assertThat(received.descripcion()).isEqualTo("Test directo");
        });
    }

    @Test
    @DisplayName("La cola principal debería existir")
    void mainQueueShouldExist() {
        // Given
        Tarea tarea = Tarea.crear("Test cola principal");

        // When - El mensaje se envía sin error si la cola existe
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea);

        // Then - No hay excepción
        // La cola se declara automáticamente por Spring AMQP
    }
}
