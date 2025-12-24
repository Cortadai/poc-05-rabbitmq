package com.example.rabbitmq.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Aplicación Consumer.
 *
 * Microservicio que escucha la cola de RabbitMQ y procesa tareas.
 * Incluye manejo de errores con retry y Dead Letter Queue.
 *
 * Puerto por defecto: 8081
 */
@SpringBootApplication
public class ConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumerApplication.class, args);
    }
}
