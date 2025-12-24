package com.example.rabbitmq.producer.controller;

import com.example.rabbitmq.common.dto.Tarea;
import com.example.rabbitmq.producer.publisher.TareaPublisher;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Controller REST para gestionar tareas.
 * Expone un endpoint para crear tareas que se encolan en RabbitMQ.
 */
@RestController
@RequestMapping("/api/v1/tareas")
@RequiredArgsConstructor
@Slf4j
public class TareaController {

    private final TareaPublisher publisher;

    /**
     * Crea una nueva tarea y la encola para procesamiento asíncrono.
     *
     * @param request DTO con la descripción de la tarea
     * @return 202 Accepted con el ID de la tarea creada
     */
    @PostMapping
    public ResponseEntity<TareaResponse> crearTarea(@Valid @RequestBody TareaRequest request) {
        log.info("Recibida petición para crear tarea: {}", request.descripcion());

        Tarea tarea = Tarea.crear(request.descripcion());
        publisher.publish(tarea);

        log.info("Tarea encolada con ID: {}", tarea.id());

        return ResponseEntity
                .accepted()
                .body(new TareaResponse(tarea.id(), "Tarea encolada para procesamiento"));
    }

    /**
     * DTO para la petición de creación de tarea.
     */
    public record TareaRequest(
            @NotBlank(message = "La descripción no puede estar vacía")
            String descripcion
    ) {}

    /**
     * DTO para la respuesta de creación de tarea.
     */
    public record TareaResponse(
            String id,
            String mensaje
    ) {}
}
