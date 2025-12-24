package com.example.rabbitmq.consumer;

import com.example.rabbitmq.config.RabbitConfig;
import com.example.rabbitmq.dto.Tarea;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Consumer que procesa las tareas recibidas de la cola de RabbitMQ.
 */
@Component
@Slf4j
public class TareaConsumer {

    /**
     * Método listener que se ejecuta cuando llega un mensaje a la cola.
     * Spring AMQP deserializa automáticamente el JSON a objeto Tarea.
     *
     * @param tarea La tarea recibida de la cola
     */
    @RabbitListener(queues = RabbitConfig.TAREAS_QUEUE)
    public void consume(Tarea tarea) {
        log.info(">>> Recibida tarea: {} - {}", tarea.id(), tarea.descripcion());

        // Simulación de procesamiento
        procesarTarea(tarea);

        log.info("<<< Tarea procesada exitosamente: {}", tarea.id());
    }

    /**
     * Lógica de negocio para procesar la tarea.
     * En este ejemplo solo simulamos un procesamiento.
     */
    private void procesarTarea(Tarea tarea) {
        // Aquí iría la lógica real de procesamiento
        // Por ejemplo: guardar en BD, llamar a otro servicio, etc.
        log.debug("Procesando tarea creada en: {}", tarea.createdAt());
    }
}
