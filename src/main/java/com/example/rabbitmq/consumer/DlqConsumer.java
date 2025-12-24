package com.example.rabbitmq.consumer;

import com.example.rabbitmq.config.RabbitConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Consumer de la Dead Letter Queue (DLQ).
 *
 * Procesa mensajes que fallaron tras agotar todos los reintentos.
 * En un sistema real, aquí se podría:
 * - Guardar en base de datos para análisis
 * - Enviar alertas al equipo
 * - Intentar reprocesar con lógica especial
 * - Notificar al usuario del fallo
 */
@Component
@Slf4j
public class DlqConsumer {

    /**
     * Listener de la DLQ.
     * Recibe el Message raw para poder acceder a headers y body.
     *
     * @param message El mensaje fallido con toda su metadata
     */
    @RabbitListener(queues = RabbitConfig.TAREAS_DLQ)
    public void handleFailedMessage(Message message) {
        String body = new String(message.getBody(), StandardCharsets.UTF_8);
        Map<String, Object> headers = message.getMessageProperties().getHeaders();

        log.error("========================================");
        log.error("MENSAJE EN DLQ (Dead Letter Queue)");
        log.error("========================================");
        log.error("Body: {}", body);
        log.error("Headers: {}", headers);
        log.error("Routing Key original: {}", message.getMessageProperties().getReceivedRoutingKey());
        log.error("Exchange original: {}", message.getMessageProperties().getReceivedExchange());
        log.error("Timestamp: {}", message.getMessageProperties().getTimestamp());
        log.error("========================================");

        // Extraer información de muerte (x-death header)
        @SuppressWarnings("unchecked")
        var xDeath = (java.util.List<Map<String, Object>>) headers.get("x-death");
        if (xDeath != null && !xDeath.isEmpty()) {
            Map<String, Object> deathInfo = xDeath.get(0);
            log.error("Motivo de muerte: {}", deathInfo.get("reason"));
            log.error("Cola original: {}", deathInfo.get("queue"));
            log.error("Conteo de muertes: {}", deathInfo.get("count"));
        }

        // Aquí iría la lógica de manejo de mensajes fallidos
        // Por ahora solo logueamos para análisis
        procesarMensajeFallido(body, headers);
    }

    /**
     * Lógica para manejar mensajes fallidos.
     * En producción, aquí se implementaría:
     * - Persistencia en BD para auditoría
     * - Envío de alertas
     * - Reprocesamiento condicional
     */
    private void procesarMensajeFallido(String body, Map<String, Object> headers) {
        // TODO: En producción, implementar persistencia y alertas
        log.warn("Mensaje fallido almacenado para análisis. Body length: {} chars", body.length());
    }
}
