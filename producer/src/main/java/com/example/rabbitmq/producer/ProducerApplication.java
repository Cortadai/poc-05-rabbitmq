package com.example.rabbitmq.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Aplicación Producer.
 *
 * Microservicio que expone un endpoint REST para crear tareas
 * y las envía a RabbitMQ para procesamiento asíncrono.
 *
 * Puerto por defecto: 8080
 */
@SpringBootApplication
public class ProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProducerApplication.class, args);
    }
}
