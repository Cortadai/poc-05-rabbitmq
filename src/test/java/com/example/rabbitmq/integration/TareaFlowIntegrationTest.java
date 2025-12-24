package com.example.rabbitmq.integration;

import com.example.rabbitmq.controller.TareaController;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests de integración para el flujo completo de tareas.
 * Valida: POST → RabbitMQ → Consumer
 */
class TareaFlowIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    @DisplayName("POST /api/v1/tareas debería devolver 202 Accepted con ID de tarea")
    void shouldReturnAcceptedWithTaskId() {
        // Given
        var request = new TareaController.TareaRequest("Tarea de prueba");

        // When
        ResponseEntity<TareaController.TareaResponse> response = restTemplate.postForEntity(
                "/api/v1/tareas",
                request,
                TareaController.TareaResponse.class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().id()).isNotBlank();
        assertThat(response.getBody().id()).hasSize(36); // UUID format
        assertThat(response.getBody().mensaje()).contains("encolada");
    }

    @Test
    @DisplayName("POST /api/v1/tareas con descripción vacía debería devolver 400 Bad Request")
    void shouldReturnBadRequestWhenDescriptionIsEmpty() {
        // Given
        var request = new TareaController.TareaRequest("");

        // When
        ResponseEntity<String> response = restTemplate.postForEntity(
                "/api/v1/tareas",
                request,
                String.class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    @DisplayName("POST /api/v1/tareas con descripción null debería devolver 400 Bad Request")
    void shouldReturnBadRequestWhenDescriptionIsNull() {
        // Given
        var request = new TareaController.TareaRequest(null);

        // When
        ResponseEntity<String> response = restTemplate.postForEntity(
                "/api/v1/tareas",
                request,
                String.class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    @DisplayName("Múltiples tareas deberían generar IDs únicos")
    void shouldGenerateUniqueIdsForMultipleTasks() {
        // Given
        var request1 = new TareaController.TareaRequest("Tarea 1");
        var request2 = new TareaController.TareaRequest("Tarea 2");

        // When
        ResponseEntity<TareaController.TareaResponse> response1 = restTemplate.postForEntity(
                "/api/v1/tareas",
                request1,
                TareaController.TareaResponse.class
        );
        ResponseEntity<TareaController.TareaResponse> response2 = restTemplate.postForEntity(
                "/api/v1/tareas",
                request2,
                TareaController.TareaResponse.class
        );

        // Then
        assertThat(response1.getBody().id()).isNotEqualTo(response2.getBody().id());
    }
}
