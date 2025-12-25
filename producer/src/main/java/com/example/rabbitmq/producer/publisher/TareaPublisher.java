package com.example.rabbitmq.producer.publisher;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.Tarea;
import com.example.rabbitmq.common.dto.TareaEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

/**
 * Servicio responsable de publicar tareas en la cola de RabbitMQ.
 *
 * Fase 5: Además de enviar a la cola principal, publica eventos
 * al Topic Exchange para que otros sistemas puedan reaccionar.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class TareaPublisher {

    private final RabbitTemplate rabbitTemplate;
    private final EventPublisher eventPublisher;

    /**
     * Publica una tarea en la cola de RabbitMQ.
     *
     * 1. Envía la tarea a la cola principal (para procesamiento)
     * 2. Publica evento CREADA al Topic Exchange (para notificaciones/audit)
     *
     * @param tarea La tarea a publicar
     */
    public void publish(Tarea tarea) {
        log.info("Publicando tarea: {}", tarea.id());

        // 1. Enviar a cola principal (compatibilidad con fases anteriores)
        rabbitTemplate.convertAndSend(RabbitConstants.TAREAS_QUEUE, tarea);
        log.debug("Tarea enviada a cola principal: {}", tarea);

        // 2. Publicar evento CREADA al Topic Exchange
        TareaEvent event = TareaEvent.creada(tarea);
        eventPublisher.publishEvent(event);
    }
}
