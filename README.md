# POC RabbitMQ con Spring Boot - Escalado Horizontal

Proyecto de aprendizaje para RabbitMQ con Spring Boot siguiendo buenas prácticas enterprise.

## Fases implementadas

- [x] **Fase 1**: Flujo básico Producer → RabbitMQ → Consumer (rama `master`)
- [x] **Fase 2**: Dead Letter Queue + Spring Retry con backoff exponencial (rama `fase-2-dlq-retry`)
- [x] **Fase 3**: Separar en microservicios (producer/consumer) (rama `fase-3-microservices`)
- [x] **Fase 4**: Múltiples consumers - escalado horizontal (rama `fase-4-scaling`)
- [ ] **Fase 5**: Exchanges y routing avanzado

## Requisitos

- Java 17+
- Maven 3.9+
- Docker Desktop

---

## Fase 4: Competing Consumers (Escalado Horizontal)

### Concepto

Múltiples instancias del consumer procesan mensajes en paralelo. RabbitMQ distribuye los mensajes entre ellos usando **round-robin**.

```
                              ┌─► [Consumer 1] ─► procesa
[Producer] ─► RabbitMQ ───────┼─► [Consumer 2] ─► procesa
              (round-robin)   └─► [Consumer 3] ─► procesa
```

### Prefetch (QoS)

El `prefetch` controla cuántos mensajes puede tener un consumer "en vuelo" (sin ACK).

| Prefetch | Comportamiento | Caso de uso |
|----------|---------------|-------------|
| 1 | Reparto muy justo, bajo throughput | Tareas largas/pesadas |
| 10-50 | Balance entre justicia y throughput | Uso general |
| 100+ | Máximo throughput, reparto desigual | Tareas muy rápidas |

Configurado en `consumer/src/main/resources/application.yml`:
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 1  # Round-robin estricto
```

---

## Quick Start

### 1. Compilar

```bash
mvn clean package -DskipTests
```

### 2. Levantar con 3 consumers

```bash
docker compose up --build --scale consumer=3
```

### 3. Enviar múltiples tareas

```bash
for i in {1..10}; do
  curl -X POST http://localhost:8080/api/v1/tareas \
    -H "Content-Type: application/json" \
    -d "{\"descripcion\": \"Tarea $i\"}"
done
```

En Windows PowerShell:
```powershell
1..10 | ForEach-Object {
  curl -X POST http://localhost:8080/api/v1/tareas -H "Content-Type: application/json" -d "{`"descripcion`": `"Tarea $_`"}"
}
```

### 4. Ver distribución en logs

```bash
docker compose logs -f consumer
```

Verás algo como:
```
demo-consumer-1  | [abc123] >>> Recibida tarea: xxx - Tarea 1
demo-consumer-2  | [def456] >>> Recibida tarea: yyy - Tarea 2
demo-consumer-3  | [ghi789] >>> Recibida tarea: zzz - Tarea 3
demo-consumer-1  | [abc123] >>> Recibida tarea: aaa - Tarea 4
...
```

---

## Probar Escalado Dinámico

### Escalar hacia arriba (más consumers)

```bash
docker compose up -d --scale consumer=5
```

### Escalar hacia abajo

```bash
docker compose up -d --scale consumer=1
```

### Ver consumers conectados

http://localhost:15672 → Connections o Channels

---

## Lo que demuestra la Fase 4

| Prueba | Qué demuestra |
|--------|---------------|
| Enviar 10 tareas con 3 consumers | Distribución round-robin |
| Escalar de 1 a 3 consumers en caliente | Escalado sin pérdida de mensajes |
| Matar un consumer mientras procesa | Los mensajes pendientes van a otros |
| Prefetch=1 vs prefetch=10 | Diferencia en distribución |

### Probar que un consumer muerto no pierde mensajes

```bash
# Terminal 1: Ver logs
docker compose logs -f consumer

# Terminal 2: Enviar muchas tareas
for i in {1..20}; do
  curl -X POST http://localhost:8080/api/v1/tareas \
    -H "Content-Type: application/json" \
    -d "{\"descripcion\": \"Tarea $i\"}"
  sleep 0.1
done

# Terminal 3: Matar un consumer mientras procesa
docker compose stop demo-consumer-1
```

Los mensajes que estaba procesando el consumer muerto serán reasignados a los demás.

---

## Estructura del Proyecto

```
demo/
├── pom.xml                     ← POM padre (multi-módulo)
├── docker-compose.yml          ← Con soporte para --scale
├── common/                     ← DTOs compartidos
├── producer/                   ← API REST (puerto 8080)
└── consumer/                   ← Listener con instance-id en logs
```

---

## Configuración Clave (Fase 4)

### application.yml del consumer

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 1              # Distribución justa

app:
  instance-id: ${HOSTNAME:local} # ID único por contenedor
```

### docker-compose.yml

```yaml
consumer:
  build: ./consumer
  # Sin container_name para permitir réplicas
  # Sin ports porque no necesita exponer
  deploy:
    replicas: 1
```

---

## Puertos

| Puerto | Servicio |
|--------|----------|
| 5672 | RabbitMQ AMQP |
| 15672 | RabbitMQ Management UI |
| 8080 | Producer (API REST) |

Los consumers no exponen puertos (no tienen API).

---

## Ramas Git

| Rama | Contenido |
|------|-----------|
| `master` | Fase 1 - Flujo básico monolítico |
| `fase-2-dlq-retry` | Fase 2 - DLQ + Spring Retry |
| `fase-3-microservices` | Fase 3 - Microservicios |
| `fase-4-scaling` | Fase 4 - Escalado horizontal (actual) |

---

## Troubleshooting

### Los mensajes no se distribuyen equitativamente

Verifica que `prefetch=1` está configurado. Con valores altos, un consumer puede acaparar mensajes.

### Error: container_name incompatible con --scale

Elimina `container_name` del servicio que quieres escalar.

### Un consumer se queda sin procesar

Revisa la Management UI → Channels. Verifica que todos los consumers están suscritos a la cola.
