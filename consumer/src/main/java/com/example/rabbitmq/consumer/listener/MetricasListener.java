package com.example.rabbitmq.consumer.listener;

import com.example.rabbitmq.common.config.RabbitConstants;
import com.example.rabbitmq.common.dto.TareaEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Listener especializado para métricas.
 *
 * Fase 5: Solo recibe eventos de finalización (tarea.completada, tarea.fallida)
 *
 * Casos de uso:
 * - Calcular tasa de éxito/fallo
 * - Métricas para dashboards (Grafana, Prometheus)
 * - Alertas basadas en umbrales
 * - SLOs/SLIs de procesamiento
 */
@Component
@Slf4j
public class MetricasListener {

    @Value("${app.instance-id:unknown}")
    private String instanceId;

    // Contadores simples para demostración
    private final AtomicLong completadas = new AtomicLong(0);
    private final AtomicLong fallidas = new AtomicLong(0);

    /**
     * Procesa eventos de finalización para métricas.
     *
     * Bindings: tarea.completada, tarea.fallida
     * (No recibe tarea.creada ni tarea.procesando)
     */
    @RabbitListener(queues = RabbitConstants.METRICAS_QUEUE)
    public void onFinalizacion(TareaEvent event) {
        switch (event.evento()) {
            case COMPLETADA -> registrarExito(event);
            case FALLIDA -> registrarFallo(event);
            default -> log.warn("[METRICS-{}] Evento inesperado: {}", instanceId, event.evento());
        }

        // Log de métricas actuales
        long total = completadas.get() + fallidas.get();
        double tasaExito = total > 0 ? (completadas.get() * 100.0 / total) : 0;

        log.info("[METRICS-{}] STATS | completadas={} | fallidas={} | total={} | tasaExito={:.1f}%",
                instanceId,
                completadas.get(),
                fallidas.get(),
                total,
                tasaExito);
    }

    private void registrarExito(TareaEvent event) {
        long count = completadas.incrementAndGet();
        log.info("[METRICS-{}] +1 COMPLETADA | tarea={} | total_completadas={}",
                instanceId, event.tareaId(), count);

        // En producción:
        // meterRegistry.counter("tareas.completadas").increment();
        // meterRegistry.timer("tareas.duracion").record(duracion);
    }

    private void registrarFallo(TareaEvent event) {
        long count = fallidas.incrementAndGet();
        log.warn("[METRICS-{}] +1 FALLIDA | tarea={} | error={} | total_fallidas={}",
                instanceId, event.tareaId(), event.detalle(), count);

        // En producción:
        // meterRegistry.counter("tareas.fallidas").increment();
        // alertService.checkThreshold(fallidas.get());
    }

    /**
     * Obtiene el conteo actual de tareas completadas.
     */
    public long getCompletadas() {
        return completadas.get();
    }

    /**
     * Obtiene el conteo actual de tareas fallidas.
     */
    public long getFallidas() {
        return fallidas.get();
    }
}
