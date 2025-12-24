package com.example.rabbitmq.producer.publisher;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.Tarea;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

/**
 * Servicio responsable de publicar tareas en la cola de RabbitMQ.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class TareaPublisher {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Publica una tarea en la cola de RabbitMQ.
     *
     * @param tarea La tarea a publicar
     */
    public void publish(Tarea tarea) {
        log.info("Publicando tarea: {}", tarea.id());
        rabbitTemplate.convertAndSend(RabbitConstants.TAREAS_QUEUE, tarea);
        log.debug("Tarea publicada exitosamente: {}", tarea);
    }
}
