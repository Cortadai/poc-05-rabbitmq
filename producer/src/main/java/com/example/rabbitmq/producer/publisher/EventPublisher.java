package com.example.rabbitmq.producer.publisher;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.TareaEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

/**
 * Servicio responsable de publicar eventos al Topic Exchange.
 *
 * Fase 5: Usa routing keys dinámicas basadas en el tipo de evento.
 *
 * Ejemplo de routing:
 * - TareaEvent.CREADA → routing key "tarea.creada"
 * - TareaEvent.COMPLETADA → routing key "tarea.completada"
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class EventPublisher {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Publica un evento de tarea al Topic Exchange.
     *
     * El routing key se determina automáticamente según el tipo de evento,
     * permitiendo que cada consumer reciba solo los eventos que le interesan.
     *
     * @param event El evento a publicar
     */
    public void publishEvent(TareaEvent event) {
        String routingKey = event.getRoutingKey();

        log.info("Publicando evento [{}] para tarea {} con routing key: {}",
                event.evento(), event.tareaId(), routingKey);

        rabbitTemplate.convertAndSend(
                RabbitConstants.TAREAS_EVENTS_EXCHANGE,
                routingKey,
                event
        );

        log.debug("Evento publicado: {}", event);
    }
}
