# POC RabbitMQ con Spring Boot

Proyecto de aprendizaje para RabbitMQ con Spring Boot siguiendo buenas prácticas enterprise.

## Fases implementadas

- [x] **Fase 1**: Flujo básico Producer → RabbitMQ → Consumer
- [x] **Fase 2**: Dead Letter Queue + Spring Retry con backoff exponencial
- [ ] **Fase 3**: Separar en microservicios (producer/consumer)
- [ ] **Fase 4**: Múltiples consumers (escalado horizontal)
- [ ] **Fase 5**: Exchanges y routing avanzado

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

---

## Fase 2: DLQ y Retry

### Conceptos

**Dead Letter Queue (DLQ)**
Cola "cementerio" donde van los mensajes que no se pudieron procesar tras N reintentos.

**Exponential Backoff**
```
Intento 1 → falla → espera 1s
Intento 2 → falla → espera 2s
Intento 3 → falla → espera 4s → DLQ
```

### Probar el DLQ

1. **Activar fallos simulados** - Edita `application.yml`:
   ```yaml
   app:
     simulate-failure-rate: 100  # 100% de fallos
   ```

2. **Reiniciar la aplicación**

3. **Enviar una tarea**:
   ```bash
   curl -X POST http://localhost:8080/api/v1/tareas \
     -H "Content-Type: application/json" \
     -d '{"descripcion": "Tarea que fallará"}'
   ```

4. **Observar en logs**:
   ```
   >>> Recibida tarea: xxx
   !!! Simulando fallo para tarea: xxx
   (espera 1s)
   >>> Recibida tarea: xxx
   !!! Simulando fallo para tarea: xxx
   (espera 2s)
   >>> Recibida tarea: xxx
   !!! Simulando fallo para tarea: xxx
   ========================================
   MENSAJE EN DLQ (Dead Letter Queue)
   ========================================
   ```

5. **Ver en RabbitMQ UI**:
   - http://localhost:15672 → Queues
   - Verás `tareas.queue` y `tareas.queue.dlq`
   - El mensaje estará en la DLQ

### Configuración de Retry

En `application.yml`:
```yaml
rabbitmq:
  retry:
    max-attempts: 3        # Número de intentos
    initial-interval: 1000 # 1 segundo inicial
    multiplier: 2.0        # Duplicar cada vez
    max-interval: 10000    # Máximo 10 segundos
```

---

## Estructura del proyecto

```
src/
├── main/java/com/example/rabbitmq/
│   ├── RabbitMqPocApplication.java
│   ├── config/
│   │   └── RabbitConfig.java         # DLQ, DLX, RetryTemplate
│   ├── controller/
│   │   └── TareaController.java
│   ├── dto/
│   │   └── Tarea.java
│   ├── publisher/
│   │   └── TareaPublisher.java
│   └── consumer/
│       ├── TareaConsumer.java        # Con simulación de fallos
│       └── DlqConsumer.java          # Procesa mensajes fallidos
└── test/java/com/example/rabbitmq/
    ├── integration/
    │   ├── AbstractIntegrationTest.java
    │   ├── TareaFlowIntegrationTest.java
    │   ├── RabbitMQConnectionTest.java
    │   └── RetryAndDlqIntegrationTest.java  # Tests de DLQ
    └── unit/
        └── TareaTest.java
```

## Tests

```bash
# Ejecutar todos los tests
mvn test

# Solo tests unitarios
mvn test -Dtest="TareaTest"

# Solo tests de integración (requiere Docker)
mvn test -Dtest="*IntegrationTest"

# Test específico de DLQ
mvn test -Dtest="RetryAndDlqIntegrationTest"
```

## Troubleshooting

### Error: Connection refused to localhost:5672

RabbitMQ no está corriendo. Ejecuta:
```bash
docker compose up -d
docker compose logs rabbitmq
```

### La cola no existe o tiene argumentos diferentes

Si cambiaste la configuración de la cola, borra la cola antigua:
1. http://localhost:15672 → Queues
2. Click en `tareas.queue` → Delete

O borra todo y reinicia:
```bash
docker compose down -v
docker compose up -d
```

### Ver logs de retry

Añade en `application.yml`:
```yaml
logging:
  level:
    org.springframework.retry: DEBUG
```
