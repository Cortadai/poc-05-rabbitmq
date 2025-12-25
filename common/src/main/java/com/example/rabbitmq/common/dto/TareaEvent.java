package com.example.rabbitmq.common.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.time.Instant;

/**
 * DTO para eventos de tareas en el sistema de mensajería.
 *
 * Fase 5: Incluye información del evento para routing.
 *
 * @param tareaId     ID de la tarea
 * @param descripcion Descripción de la tarea
 * @param evento      Tipo de evento (CREADA, PROCESANDO, COMPLETADA, FALLIDA)
 * @param timestamp   Momento del evento
 * @param detalle     Información adicional del evento (opcional)
 */
public record TareaEvent(
        String tareaId,
        String descripcion,
        EventoTipo evento,
        Instant timestamp,
        String detalle
) {
    /**
     * Tipos de eventos de tarea.
     */
    public enum EventoTipo {
        CREADA,
        PROCESANDO,
        COMPLETADA,
        FALLIDA
    }

    /**
     * Factory para evento de tarea creada.
     */
    public static TareaEvent creada(Tarea tarea) {
        return new TareaEvent(
                tarea.id(),
                tarea.descripcion(),
                EventoTipo.CREADA,
                Instant.now(),
                "Tarea creada y encolada"
        );
    }

    /**
     * Factory para evento de tarea en procesamiento.
     */
    public static TareaEvent procesando(Tarea tarea, String consumerId) {
        return new TareaEvent(
                tarea.id(),
                tarea.descripcion(),
                EventoTipo.PROCESANDO,
                Instant.now(),
                "Procesando en consumer: " + consumerId
        );
    }

    /**
     * Factory para evento de tarea completada.
     */
    public static TareaEvent completada(Tarea tarea, String consumerId) {
        return new TareaEvent(
                tarea.id(),
                tarea.descripcion(),
                EventoTipo.COMPLETADA,
                Instant.now(),
                "Completada por consumer: " + consumerId
        );
    }

    /**
     * Factory para evento de tarea fallida.
     */
    public static TareaEvent fallida(Tarea tarea, String error) {
        return new TareaEvent(
                tarea.id(),
                tarea.descripcion(),
                EventoTipo.FALLIDA,
                Instant.now(),
                "Error: " + error
        );
    }

    /**
     * Obtiene la routing key correspondiente a este evento.
     * @JsonIgnore evita que Jackson serialice este método como propiedad JSON.
     */
    @JsonIgnore
    public String getRoutingKey() {
        return switch (evento) {
            case CREADA -> "tarea.creada";
            case PROCESANDO -> "tarea.procesando";
            case COMPLETADA -> "tarea.completada";
            case FALLIDA -> "tarea.fallida";
        };
    }
}
