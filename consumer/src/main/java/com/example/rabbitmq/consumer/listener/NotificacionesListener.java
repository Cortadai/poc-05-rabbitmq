package com.example.rabbitmq.consumer.listener;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.TareaEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Listener especializado para notificaciones.
 *
 * Fase 5: Recibe TODOS los eventos de tareas (tarea.*)
 *
 * Casos de uso:
 * - Enviar emails de notificación
 * - Push notifications a apps móviles
 * - Actualizar dashboards en tiempo real via WebSockets
 */
@Component
@Slf4j
public class NotificacionesListener {

    @Value("${app.instance-id:unknown}")
    private String instanceId;

    /**
     * Procesa eventos para generar notificaciones.
     *
     * Binding: tarea.* → recibe tarea.creada, tarea.procesando, tarea.completada, tarea.fallida
     */
    @RabbitListener(queues = RabbitConstants.NOTIFICACIONES_QUEUE)
    public void onTareaEvent(TareaEvent event) {
        log.info("[NOTIF-{}] Evento recibido: [{}] tarea={} - {}",
                instanceId,
                event.evento(),
                event.tareaId(),
                event.descripcion());

        // Simular envío de notificación según tipo de evento
        switch (event.evento()) {
            case CREADA -> notificarCreacion(event);
            case PROCESANDO -> notificarProcesando(event);
            case COMPLETADA -> notificarCompletada(event);
            case FALLIDA -> notificarFallo(event);
        }
    }

    private void notificarCreacion(TareaEvent event) {
        log.info("[NOTIF-{}] >>> Enviando notificación de CREACIÓN: {}",
                instanceId, event.tareaId());
        // Aquí iría la lógica real de envío de notificación
    }

    private void notificarProcesando(TareaEvent event) {
        log.info("[NOTIF-{}] >>> Enviando notificación de PROCESAMIENTO: {}",
                instanceId, event.tareaId());
    }

    private void notificarCompletada(TareaEvent event) {
        log.info("[NOTIF-{}] >>> Enviando notificación de COMPLETADO: {}",
                instanceId, event.tareaId());
    }

    private void notificarFallo(TareaEvent event) {
        log.warn("[NOTIF-{}] >>> Enviando notificación de FALLO: {} - {}",
                instanceId, event.tareaId(), event.detalle());
    }
}
