package com.example.rabbitmq.common.config;

/**
 * Constantes compartidas para la configuración de RabbitMQ.
 *
 * Este archivo es compartido entre producer y consumers para asegurar
 * que todos usan los mismos nombres de colas, exchanges y routing keys.
 *
 * Fase 5: Topic Exchange con routing avanzado.
 */
public final class RabbitConstants {

    private RabbitConstants() {
        // Utility class - no instanciar
    }

    // ==================== EXCHANGES ====================

    /**
     * Topic Exchange para eventos de tareas.
     * Permite routing basado en patrones con wildcards.
     */
    public static final String TAREAS_EVENTS_EXCHANGE = "tareas.events.exchange";

    /**
     * Dead Letter Exchange - enruta mensajes fallidos a la DLQ.
     */
    public static final String TAREAS_DLX = "tareas.exchange.dlx";

    // ==================== COLAS ====================

    /**
     * Cola principal para tareas (compatibilidad con fases anteriores).
     */
    public static final String TAREAS_QUEUE = "tareas.queue";

    /**
     * Dead Letter Queue - donde van los mensajes que fallan tras N reintentos.
     */
    public static final String TAREAS_DLQ = "tareas.queue.dlq";

    /**
     * Cola de notificaciones - recibe TODOS los eventos de tareas.
     * Binding: tarea.* (cualquier evento de tarea de un nivel)
     */
    public static final String NOTIFICACIONES_QUEUE = "notificaciones.queue";

    /**
     * Cola de auditoría - recibe TODOS los eventos para logging completo.
     * Binding: tarea.# (cualquier evento de tarea, cualquier profundidad)
     */
    public static final String AUDIT_QUEUE = "audit.queue";

    /**
     * Cola de métricas - solo eventos de finalización.
     * Bindings: tarea.completada, tarea.fallida
     */
    public static final String METRICAS_QUEUE = "metricas.queue";

    // ==================== ROUTING KEYS ====================

    /**
     * Routing keys para eventos de tareas.
     * El producer usa estas keys para enrutar mensajes.
     */
    public static final String RK_TAREA_CREADA = "tarea.creada";
    public static final String RK_TAREA_PROCESANDO = "tarea.procesando";
    public static final String RK_TAREA_COMPLETADA = "tarea.completada";
    public static final String RK_TAREA_FALLIDA = "tarea.fallida";

    // ==================== BINDING PATTERNS ====================

    /**
     * Patrones de binding para Topic Exchange.
     *
     * Wildcards:
     * - * (asterisco): exactamente UNA palabra
     * - # (hash): CERO o más palabras
     *
     * Ejemplos:
     * - tarea.* → tarea.creada, tarea.completada (NO tarea.sub.evento)
     * - tarea.# → tarea.creada, tarea.completada, tarea.sub.evento
     */
    public static final String PATTERN_TODAS_TAREAS = "tarea.*";
    public static final String PATTERN_AUDIT_TODO = "tarea.#";
}
