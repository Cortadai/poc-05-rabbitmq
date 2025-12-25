package com.example.rabbitmq.consumer.listener;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.Tarea;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Random;

/**
 * Listener que procesa las tareas recibidas de la cola de RabbitMQ.
 *
 * Fase 4: Soporta múltiples instancias (Competing Consumers pattern).
 * Cada instancia tiene un ID único para identificar quién procesa cada mensaje.
 */
@Component
@Slf4j
public class TareaListener {

    private final Random random = new Random();

    /**
     * Identificador único de esta instancia del consumer.
     * En Docker, será el HOSTNAME (ID del contenedor).
     */
    @Value("${app.instance-id:unknown}")
    private String instanceId;

    /**
     * Porcentaje de fallos simulados (0-100).
     * 0 = sin fallos, 100 = siempre falla.
     */
    @Value("${app.simulate-failure-rate:0}")
    private int failureRate;

    @PostConstruct
    public void init() {
        log.info("==============================================");
        log.info("Consumer iniciado - Instance ID: {}", instanceId);
        log.info("==============================================");
    }

    /**
     * Método listener que se ejecuta cuando llega un mensaje a la cola.
     *
     * Con prefetch=1, los mensajes se distribuyen equitativamente entre
     * todas las instancias del consumer (round-robin).
     *
     * @param tarea La tarea recibida de la cola
     */
    @RabbitListener(queues = RabbitConstants.TAREAS_QUEUE)
    public void consume(Tarea tarea) {
        log.info("[{}] >>> Recibida tarea: {} - {}", instanceId, tarea.id(), tarea.descripcion());

        // Simular fallo si está configurado
        if (shouldSimulateFailure()) {
            log.warn("[{}] !!! Simulando fallo para tarea: {} (failureRate={}%)",
                    instanceId, tarea.id(), failureRate);
            throw new RuntimeException("Fallo simulado para testing - tarea: " + tarea.id());
        }

        // Procesamiento normal
        procesarTarea(tarea);

        log.info("[{}] <<< Tarea procesada exitosamente: {}", instanceId, tarea.id());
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
        log.debug("[{}] Procesando tarea creada en: {}", instanceId, tarea.createdAt());

        // Simulación de procesamiento (más lento para ver distribución)
        try {
            Thread.sleep(500); // 500ms para ver mejor la distribución
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Procesamiento interrumpido", e);
        }
    }
}
