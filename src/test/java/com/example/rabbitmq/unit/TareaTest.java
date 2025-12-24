package com.example.rabbitmq.unit;

import com.example.rabbitmq.dto.Tarea;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitarios para el DTO Tarea.
 */
class TareaTest {

    @Test
    @DisplayName("Tarea.crear() debería generar un ID único")
    void crearShouldGenerateUniqueId() {
        // When
        Tarea tarea1 = Tarea.crear("Descripción 1");
        Tarea tarea2 = Tarea.crear("Descripción 2");

        // Then
        assertThat(tarea1.id()).isNotBlank();
        assertThat(tarea2.id()).isNotBlank();
        assertThat(tarea1.id()).isNotEqualTo(tarea2.id());
    }

    @Test
    @DisplayName("Tarea.crear() debería establecer la descripción correctamente")
    void crearShouldSetDescription() {
        // Given
        String descripcion = "Mi tarea de prueba";

        // When
        Tarea tarea = Tarea.crear(descripcion);

        // Then
        assertThat(tarea.descripcion()).isEqualTo(descripcion);
    }

    @Test
    @DisplayName("Tarea.crear() debería generar timestamp de creación")
    void crearShouldGenerateCreatedAt() {
        // Given
        Instant before = Instant.now();

        // When
        Tarea tarea = Tarea.crear("Tarea");

        // Then
        Instant after = Instant.now();
        assertThat(tarea.createdAt()).isNotNull();
        assertThat(tarea.createdAt()).isBetween(before, after);
    }

    @Test
    @DisplayName("Tarea debería ser inmutable (record)")
    void tareaShouldBeImmutable() {
        // Given
        String id = "123";
        String descripcion = "Test";
        Instant createdAt = Instant.now();

        // When
        Tarea tarea = new Tarea(id, descripcion, createdAt);

        // Then
        assertThat(tarea.id()).isEqualTo(id);
        assertThat(tarea.descripcion()).isEqualTo(descripcion);
        assertThat(tarea.createdAt()).isEqualTo(createdAt);
    }

    @Test
    @DisplayName("Dos Tareas con mismos valores deberían ser iguales")
    void tareasWithSameValuesShouldBeEqual() {
        // Given
        Instant now = Instant.now();
        Tarea tarea1 = new Tarea("id-1", "desc", now);
        Tarea tarea2 = new Tarea("id-1", "desc", now);

        // Then
        assertThat(tarea1).isEqualTo(tarea2);
        assertThat(tarea1.hashCode()).isEqualTo(tarea2.hashCode());
    }
}
