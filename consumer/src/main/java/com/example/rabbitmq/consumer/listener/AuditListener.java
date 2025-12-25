package com.example.rabbitmq.consumer.listener;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.TareaEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Listener especializado para auditoría.
 *
 * Fase 5: Recibe TODOS los eventos de tareas (tarea.#)
 *
 * El binding tarea.# captura absolutamente todo, incluso eventos
 * con routing keys más profundas como tarea.sub.evento.
 *
 * Casos de uso:
 * - Logging completo para compliance
 * - Trazabilidad de todas las operaciones
 * - Almacenamiento en base de datos de auditoría
 * - Integración con SIEM
 */
@Component
@Slf4j
public class AuditListener {

    @Value("${app.instance-id:unknown}")
    private String instanceId;

    /**
     * Registra TODOS los eventos para auditoría completa.
     *
     * Binding: tarea.# → recibe cualquier evento que comience con "tarea."
     */
    @RabbitListener(queues = RabbitConstants.AUDIT_QUEUE)
    public void onTareaEvent(TareaEvent event) {
        // Log estructurado para auditoría
        log.info("[AUDIT-{}] REGISTRO | evento={} | tareaId={} | descripcion={} | timestamp={} | detalle={}",
                instanceId,
                event.evento(),
                event.tareaId(),
                event.descripcion(),
                event.timestamp(),
                event.detalle());

        // En producción, aquí iría:
        // - Persistencia en base de datos de auditoría
        // - Envío a sistema centralizado de logs (ELK, Splunk, etc.)
        // - Registro en blockchain para immutabilidad (en casos críticos)
    }
}
