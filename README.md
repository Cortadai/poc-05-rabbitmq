# POC RabbitMQ con Spring Boot - Microservicios

Proyecto de aprendizaje para RabbitMQ con Spring Boot siguiendo buenas prácticas enterprise.

## Fases implementadas

- [x] **Fase 1**: Flujo básico Producer → RabbitMQ → Consumer (rama `master`)
- [x] **Fase 2**: Dead Letter Queue + Spring Retry con backoff exponencial (rama `fase-2-dlq-retry`)
- [x] **Fase 3**: Separar en microservicios (producer/consumer) (rama `fase-3-microservices`)
- [ ] **Fase 4**: Múltiples consumers (escalado horizontal)
- [ ] **Fase 5**: Exchanges y routing avanzado

## Requisitos

- Java 17+
- Maven 3.9+
- Docker Desktop

## Estructura del Proyecto (Fase 3)

```
demo/
├── pom.xml                     ← POM padre (multi-módulo)
├── docker-compose.yml          ← RabbitMQ + Producer + Consumer
├── common/                     ← Módulo compartido (DTOs, constantes)
│   ├── pom.xml
│   └── src/main/java/.../common/
│       ├── dto/Tarea.java
│       └── config/RabbitConstants.java
├── producer/                   ← Microservicio Producer (puerto 8080)
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/main/java/.../producer/
│       ├── ProducerApplication.java
│       ├── config/RabbitConfig.java
│       ├── controller/TareaController.java
│       └── publisher/TareaPublisher.java
└── consumer/                   ← Microservicio Consumer (puerto 8081)
    ├── pom.xml
    ├── Dockerfile
    └── src/main/java/.../consumer/
        ├── ConsumerApplication.java
        ├── config/RabbitConfig.java
        └── listener/
            ├── TareaListener.java
            └── DlqListener.java
```

---

## Quick Start

### Opción 1: Ejecución local (desarrollo)

#### 1. Levantar RabbitMQ

```bash
docker compose up -d rabbitmq
```

Verifica que está corriendo:
- Management UI: http://localhost:15672 (guest/guest)

#### 2. Compilar el proyecto

```bash
mvn clean install -DskipTests
```

#### 3. Ejecutar Producer (Terminal 1)

```bash
cd producer
mvn spring-boot:run
```

#### 4. Ejecutar Consumer (Terminal 2)

```bash
cd consumer
mvn spring-boot:run
```

#### 5. Probar el endpoint

```bash
curl -X POST http://localhost:8080/api/v1/tareas \
  -H "Content-Type: application/json" \
  -d '{"descripcion": "Mi primera tarea"}'
```

---

### Opción 2: Docker Compose (todo containerizado)

#### 1. Compilar los módulos

```bash
mvn clean package -DskipTests
```

#### 2. Levantar todo el stack

```bash
docker compose up --build
```

#### 3. Probar

```bash
curl -X POST http://localhost:8080/api/v1/tareas \
  -H "Content-Type: application/json" \
  -d '{"descripcion": "Tarea desde Docker"}'
```

---

## Lo que demuestra la Fase 3

| Prueba | Qué demuestra |
|--------|---------------|
| Arrancar solo Producer, enviar mensajes | Mensajes esperan en cola |
| Arrancar Consumer después | Procesa mensajes pendientes |
| Tirar Consumer mientras Producer envía | Producer no se entera, sigue funcionando |
| Levantar Consumer de nuevo | No se perdió nada |

### Probar desacoplamiento

```bash
# Terminal 1: Solo Producer
cd producer && mvn spring-boot:run

# Enviar mensajes (Consumer no está corriendo)
curl -X POST http://localhost:8080/api/v1/tareas \
  -H "Content-Type: application/json" \
  -d '{"descripcion": "Mensaje 1"}'

curl -X POST http://localhost:8080/api/v1/tareas \
  -H "Content-Type: application/json" \
  -d '{"descripcion": "Mensaje 2"}'

# Ver mensajes en cola: http://localhost:15672 → Queues → tareas.queue

# Terminal 2: Arrancar Consumer (procesará los mensajes pendientes)
cd consumer && mvn spring-boot:run
```

---

## Probar DLQ (Dead Letter Queue)

1. Edita `consumer/src/main/resources/application.yml`:
   ```yaml
   app:
     simulate-failure-rate: 100  # 100% de fallos
   ```

2. Reinicia el consumer

3. Envía una tarea:
   ```bash
   curl -X POST http://localhost:8080/api/v1/tareas \
     -H "Content-Type: application/json" \
     -d '{"descripcion": "Tarea que fallará"}'
   ```

4. Observa en los logs del consumer:
   - 3 intentos con backoff exponencial (1s → 2s → 4s)
   - Mensaje enviado a DLQ

5. Ver la DLQ: http://localhost:15672 → Queues → `tareas.queue.dlq`

---

## Tests

```bash
# Compilar y ejecutar todos los tests
mvn clean test

# Solo tests del producer
mvn test -pl producer

# Solo tests del consumer
mvn test -pl consumer
```

---

## Puertos

| Puerto | Servicio |
|--------|----------|
| 5672 | RabbitMQ AMQP |
| 15672 | RabbitMQ Management UI |
| 8080 | Producer (API REST) |
| 8081 | Consumer |

---

## Ramas Git

| Rama | Contenido |
|------|-----------|
| `master` | Fase 1 - Flujo básico monolítico |
| `fase-2-dlq-retry` | Fase 2 - DLQ + Spring Retry |
| `fase-3-microservices` | Fase 3 - Microservicios (actual) |

Para ver una fase anterior:
```bash
git checkout master           # Fase 1
git checkout fase-2-dlq-retry # Fase 2
```

---

## Troubleshooting

### Error: Connection refused to localhost:5672

RabbitMQ no está corriendo:
```bash
docker compose up -d rabbitmq
docker compose logs rabbitmq
```

### La cola tiene argumentos diferentes

Si cambiaste la configuración de la cola, elimínala:
1. http://localhost:15672 → Queues
2. Click en `tareas.queue` → Delete

O reinicia todo:
```bash
docker compose down -v
docker compose up -d
```

### El consumer no procesa mensajes

Verifica que esté conectado:
```bash
# Logs del consumer
docker compose logs -f consumer
```
