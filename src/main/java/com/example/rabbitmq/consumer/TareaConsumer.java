package com.example.rabbitmq.consumer;

import com.example.rabbitmq.config.RabbitConfig;
import com.example.rabbitmq.dto.Tarea;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Random;

/**
 * Consumer que procesa las tareas recibidas de la cola de RabbitMQ.
 *
 * Fase 2: Incluye simulación de fallos para probar el mecanismo de retry y DLQ.
 */
@Component
@Slf4j
public class TareaConsumer {

    private final Random random = new Random();

    /**
     * Porcentaje de fallos simulados (0-100).
     * 0 = sin fallos, 100 = siempre falla.
     * Configurable vía application.yml o variable de entorno.
     */
    @Value("${app.simulate-failure-rate:0}")
    private int failureRate;

    /**
     * Método listener que se ejecuta cuando llega un mensaje a la cola.
     * Spring AMQP deserializa automáticamente el JSON a objeto Tarea.
     *
     * Si falla, Spring Retry reintentará según la configuración.
     * Tras agotar reintentos, el mensaje va a la DLQ.
     *
     * @param tarea La tarea recibida de la cola
     */
    @RabbitListener(queues = RabbitConfig.TAREAS_QUEUE)
    public void consume(Tarea tarea) {
        log.info(">>> Recibida tarea: {} - {}", tarea.id(), tarea.descripcion());

        // Simular fallo si está configurado
        if (shouldSimulateFailure()) {
            log.warn("!!! Simulando fallo para tarea: {} (failureRate={}%)", tarea.id(), failureRate);
            throw new RuntimeException("Fallo simulado para testing - tarea: " + tarea.id());
        }

        // Procesamiento normal
        procesarTarea(tarea);

        log.info("<<< Tarea procesada exitosamente: {}", tarea.id());
    }

    /**
     * Determina si se debe simular un fallo basándose en el porcentaje configurado.
     */
    private boolean shouldSimulateFailure() {
        return failureRate > 0 && random.nextInt(100) < failureRate;
    }

    /**
     * Lógica de negocio para procesar la tarea.
     */
    private void procesarTarea(Tarea tarea) {
        log.debug("Procesando tarea creada en: {}", tarea.createdAt());

        // Simulación de procesamiento (tiempo de trabajo)
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Procesamiento interrumpido", e);
        }
    }
}
