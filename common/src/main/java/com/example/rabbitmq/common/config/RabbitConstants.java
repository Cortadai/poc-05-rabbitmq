package com.example.rabbitmq.common.config;

/**
 * Constantes compartidas para la configuración de RabbitMQ.
 *
 * Este archivo es compartido entre producer y consumer para asegurar
 * que ambos usan los mismos nombres de colas y exchanges.
 */
public final class RabbitConstants {

    private RabbitConstants() {
        // Utility class - no instanciar
    }

    // ==================== COLAS ====================

    /**
     * Cola principal para tareas.
     */
    public static final String TAREAS_QUEUE = "tareas.queue";

    /**
     * Dead Letter Queue - donde van los mensajes que fallan tras N reintentos.
     */
    public static final String TAREAS_DLQ = "tareas.queue.dlq";

    // ==================== EXCHANGES ====================

    /**
     * Dead Letter Exchange - enruta mensajes fallidos a la DLQ.
     */
    public static final String TAREAS_DLX = "tareas.exchange.dlx";
}
