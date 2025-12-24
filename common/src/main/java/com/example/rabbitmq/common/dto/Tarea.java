package com.example.rabbitmq.common.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * DTO para representar una tarea en el sistema de mensajería.
 * Inmutable por diseño (record de Java 17+).
 *
 * Este DTO es compartido entre producer y consumer.
 *
 * @param id          Identificador único de la tarea (UUID)
 * @param descripcion Descripción de la tarea a realizar
 * @param createdAt   Timestamp de creación de la tarea
 */
public record Tarea(
        String id,
        String descripcion,
        Instant createdAt
) {
    /**
     * Factory method para crear una nueva tarea con ID y timestamp generados automáticamente.
     *
     * @param descripcion Descripción de la tarea
     * @return Nueva instancia de Tarea con ID único y timestamp actual
     */
    public static Tarea crear(String descripcion) {
        return new Tarea(
                UUID.randomUUID().toString(),
                descripcion,
                Instant.now()
        );
    }
}
