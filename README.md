# POC RabbitMQ con Spring Boot

Proyecto de aprendizaje para RabbitMQ con Spring Boot siguiendo buenas prácticas enterprise.

## Fase 1: Mínimo Viable

Flujo básico: `POST /api/v1/tareas` → RabbitMQ → Consumer (log)

## Requisitos

- Java 17+
- Maven 3.9+
- Docker Desktop

## Quick Start

### 1. Levantar RabbitMQ

```bash
docker compose up -d
```

Verifica que está corriendo:
- Management UI: http://localhost:15672 (guest/guest)

### 2. Compilar el proyecto

```bash
mvn clean compile
```

### 3. Ejecutar la aplicación

```bash
mvn spring-boot:run
```

### 4. Probar el endpoint

```bash
# Crear una tarea
curl -X POST http://localhost:8080/api/v1/tareas \
  -H "Content-Type: application/json" \
  -d '{"descripcion": "Mi primera tarea"}'

# Respuesta esperada:
# {"id":"uuid-generado","mensaje":"Tarea encolada para procesamiento"}
```

### 5. Verificar en logs

Deberías ver en la consola:
```
>>> Recibida tarea: uuid - Mi primera tarea
<<< Tarea procesada exitosamente: uuid
```

### 6. Ver en RabbitMQ Management UI

1. Abre http://localhost:15672
2. Login: guest / guest
3. Ve a la pestaña "Queues"
4. Deberías ver la cola `tareas.queue`

## Tests

```bash
# Ejecutar todos los tests
mvn test

# Solo tests unitarios
mvn test -Dtest="**/unit/*"

# Solo tests de integración (requiere Docker)
mvn test -Dtest="**/integration/*"
```

## Estructura del proyecto

```
src/
├── main/java/com/example/rabbitmq/
│   ├── RabbitMqPocApplication.java   # Punto de entrada
│   ├── config/
│   │   └── RabbitConfig.java         # Configuración RabbitMQ
│   ├── controller/
│   │   └── TareaController.java      # REST API
│   ├── dto/
│   │   └── Tarea.java                # Modelo de datos
│   ├── publisher/
│   │   └── TareaPublisher.java       # Envía mensajes
│   └── consumer/
│       └── TareaConsumer.java        # Recibe mensajes
└── test/java/com/example/rabbitmq/
    ├── integration/                   # Tests con RabbitMQ real
    └── unit/                          # Tests unitarios
```

## Criterios de éxito Fase 1

- [x] RabbitMQ levanta con `docker compose up -d`
- [ ] La aplicación arranca sin errores
- [ ] `POST /api/v1/tareas` devuelve `202 Accepted` con ID
- [ ] El consumer loguea el mensaje recibido
- [ ] La cola es visible en RabbitMQ Management UI
- [ ] Tests pasan

## Troubleshooting

### Error: Connection refused to localhost:5672

RabbitMQ no está corriendo. Ejecuta:
```bash
docker compose up -d
docker compose logs rabbitmq
```

### Error: Docker no está instalado

Los tests de integración requieren Docker para Testcontainers.
Instala Docker Desktop desde: https://www.docker.com/products/docker-desktop

## Próximas fases

- **Fase 2**: Dead Letter Queue + Retry con backoff
- **Fase 3**: Separar en microservicios (producer/consumer)
- **Fase 4**: Múltiples consumers (escalado horizontal)
- **Fase 5**: Exchanges y routing avanzado
