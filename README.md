# POC RabbitMQ con Spring Boot - Topic Exchange

Proyecto de aprendizaje para RabbitMQ con Spring Boot siguiendo buenas prácticas enterprise.

## Fases implementadas

- [x] **Fase 1**: Flujo básico Producer → RabbitMQ → Consumer (rama `master`)
- [x] **Fase 2**: Dead Letter Queue + Spring Retry con backoff exponencial (rama `fase-2-dlq-retry`)
- [x] **Fase 3**: Separar en microservicios (producer/consumer) (rama `fase-3-microservices`)
- [x] **Fase 4**: Múltiples consumers - escalado horizontal (rama `fase-4-scaling`)
- [x] **Fase 5**: Topic Exchange y routing avanzado (rama `fase-5-exchanges`)

## Requisitos

- Java 17+
- Maven 3.9+
- Docker Desktop

---

## Fase 5: Topic Exchange y Routing Avanzado

### Concepto

El **Topic Exchange** permite enrutar mensajes basándose en **patrones de routing keys**. Esto habilita:
- **Pub/Sub selectivo**: cada consumidor recibe solo los eventos que le interesan
- **Desacoplamiento total**: el producer no conoce a los consumers
- **Especialización de consumers**: cada uno con su responsabilidad única

### Arquitectura

```
                                         ┌─► notificaciones.queue ─► [NotificacionesListener]
                                         │   binding: tarea.*           (todos los eventos)
[Producer] ─► tareas.events.exchange ────┼─► audit.queue ─► [AuditListener]
              (topic exchange)           │   binding: tarea.#           (log completo)
                                         └─► metricas.queue ─► [MetricasListener]
                                             bindings: tarea.completada  (solo finalizaciones)
                                                       tarea.fallida
```

### Routing Keys y Bindings

| Routing Key | Significado | Quién lo envía |
|-------------|-------------|----------------|
| `tarea.creada` | Tarea nueva creada | Producer |
| `tarea.procesando` | Consumer empezó a procesar | Consumer |
| `tarea.completada` | Tarea procesada con éxito | Consumer |
| `tarea.fallida` | Tarea falló | Consumer |

| Binding Pattern | Cola destino | Qué recibe |
|-----------------|--------------|------------|
| `tarea.*` | notificaciones.queue | Todos los eventos de un nivel |
| `tarea.#` | audit.queue | Absolutamente todo |
| `tarea.completada` | metricas.queue | Solo éxitos |
| `tarea.fallida` | metricas.queue | Solo fallos |

### Wildcards de Topic Exchange

| Wildcard | Significado | Ejemplo |
|----------|-------------|---------|
| `*` | Exactamente UNA palabra | `tarea.*` → `tarea.creada` ✓, `tarea.sub.evento` ✗ |
| `#` | CERO o más palabras | `tarea.#` → `tarea.creada` ✓, `tarea.sub.evento` ✓ |

---

## Quick Start

### 1. Compilar

```bash
mvn clean package -DskipTests
```

### 2. Levantar

```bash
docker compose up --build
```

### 3. Enviar tareas

```bash
# Una tarea
curl -X POST http://localhost:8080/api/v1/tareas \
  -H "Content-Type: application/json" \
  -d '{"descripcion": "Mi primera tarea"}'

# Múltiples tareas
for i in {1..5}; do
  curl -X POST http://localhost:8080/api/v1/tareas \
    -H "Content-Type: application/json" \
    -d "{\"descripcion\": \"Tarea $i\"}"
done
```

En Windows PowerShell:
```powershell
1..5 | ForEach-Object {
  curl -X POST http://localhost:8080/api/v1/tareas -H "Content-Type: application/json" -d "{`"descripcion`": `"Tarea $_`"}"
}
```

### 4. Ver logs

```bash
docker compose logs -f consumer
```

Verás logs de los diferentes listeners:
```
[abc123] >>> Recibida tarea: xxx - Tarea 1
[NOTIF-abc123] Evento recibido: [CREADA] tarea=xxx
[AUDIT-abc123] REGISTRO | evento=CREADA | tareaId=xxx
[abc123] <<< Tarea procesada exitosamente: xxx
[NOTIF-abc123] Evento recibido: [COMPLETADA] tarea=xxx
[AUDIT-abc123] REGISTRO | evento=COMPLETADA | tareaId=xxx
[METRICS-abc123] +1 COMPLETADA | tarea=xxx | total_completadas=1
```

---

## Lo que demuestra la Fase 5

| Prueba | Qué demuestra |
|--------|---------------|
| Enviar tarea y ver logs | Cada listener recibe sus eventos según el binding |
| Ver notificaciones.queue | Recibe 4 eventos por tarea (creada, procesando, completada/fallida x2) |
| Ver audit.queue | Recibe exactamente lo mismo que notificaciones |
| Ver metricas.queue | Solo recibe completada y fallida (2 eventos por tarea) |
| Simular fallo (APP_SIMULATE_FAILURE_RATE=100) | Métricas cuenta fallidas |

### Ver colas en RabbitMQ Management

http://localhost:15672 → Queues

- `tareas.queue` - Cola principal de trabajo
- `notificaciones.queue` - Eventos para notificaciones
- `audit.queue` - Log completo para auditoría
- `metricas.queue` - Solo finalizaciones

---

## Estructura del Proyecto

```
demo/
├── pom.xml                     ← POM padre (multi-módulo)
├── docker-compose.yml          ← Con soporte para --scale
├── common/                     ← DTOs y constantes compartidas
│   └── src/main/java/.../
│       ├── config/RabbitConstants.java   ← Exchanges, queues, routing keys
│       └── dto/
│           ├── Tarea.java
│           └── TareaEvent.java           ← DTO para eventos
├── producer/                   ← API REST (puerto 8080)
│   └── src/main/java/.../
│       ├── config/RabbitConfig.java      ← TopicExchange
│       └── publisher/
│           ├── TareaPublisher.java       ← Publica tareas + eventos
│           └── EventPublisher.java       ← Publica al Topic Exchange
└── consumer/                   ← Listeners especializados
    └── src/main/java/.../
        ├── config/RabbitConfig.java      ← Queues, bindings
        └── listener/
            ├── TareaListener.java        ← Procesa + publica eventos
            ├── NotificacionesListener.java ← tarea.*
            ├── AuditListener.java        ← tarea.#
            ├── MetricasListener.java     ← tarea.completada/fallida
            └── DlqListener.java          ← Mensajes fallidos
```

---

## Flujo de Eventos

```
1. Producer crea tarea:
   ├─► Cola: tareas.queue (para procesamiento)
   └─► Exchange: tareas.events.exchange con key "tarea.creada"
       ├─► notificaciones.queue (match: tarea.*)
       └─► audit.queue (match: tarea.#)

2. Consumer inicia procesamiento:
   └─► Exchange: tareas.events.exchange con key "tarea.procesando"
       ├─► notificaciones.queue
       └─► audit.queue

3. Consumer termina (éxito):
   └─► Exchange: tareas.events.exchange con key "tarea.completada"
       ├─► notificaciones.queue
       ├─► audit.queue
       └─► metricas.queue (match exacto)

3b. Consumer termina (fallo):
   └─► Exchange: tareas.events.exchange con key "tarea.fallida"
       ├─► notificaciones.queue
       ├─► audit.queue
       └─► metricas.queue (match exacto)
```

---

## Configuración Clave (Fase 5)

### RabbitConstants.java

```java
// Exchanges
public static final String TAREAS_EVENTS_EXCHANGE = "tareas.events.exchange";

// Colas especializadas
public static final String NOTIFICACIONES_QUEUE = "notificaciones.queue";
public static final String AUDIT_QUEUE = "audit.queue";
public static final String METRICAS_QUEUE = "metricas.queue";

// Routing keys
public static final String RK_TAREA_CREADA = "tarea.creada";
public static final String RK_TAREA_COMPLETADA = "tarea.completada";
...

// Binding patterns
public static final String PATTERN_TODAS_TAREAS = "tarea.*";
public static final String PATTERN_AUDIT_TODO = "tarea.#";
```

### Bindings en RabbitConfig.java (Consumer)

```java
@Bean
public Binding notificacionesBinding(Queue notificacionesQueue, TopicExchange exchange) {
    return BindingBuilder.bind(notificacionesQueue).to(exchange).with("tarea.*");
}

@Bean
public Binding auditBinding(Queue auditQueue, TopicExchange exchange) {
    return BindingBuilder.bind(auditQueue).to(exchange).with("tarea.#");
}

@Bean
public Binding metricasCompletadaBinding(Queue metricasQueue, TopicExchange exchange) {
    return BindingBuilder.bind(metricasQueue).to(exchange).with("tarea.completada");
}
```

---

## Puertos

| Puerto | Servicio |
|--------|----------|
| 5672 | RabbitMQ AMQP |
| 15672 | RabbitMQ Management UI |
| 8080 | Producer (API REST) |

---

## Ramas Git

| Rama | Contenido |
|------|-----------|
| `master` | Fase 1 - Flujo básico monolítico |
| `fase-2-dlq-retry` | Fase 2 - DLQ + Spring Retry |
| `fase-3-microservices` | Fase 3 - Microservicios |
| `fase-4-scaling` | Fase 4 - Escalado horizontal |
| `fase-5-exchanges` | Fase 5 - Topic Exchange (actual) |

---

## Troubleshooting

### No veo las colas especializadas

Las colas se crean cuando el consumer arranca. Verifica que el consumer está corriendo:
```bash
docker compose logs consumer
```

### Los eventos no llegan a métricas

La cola de métricas solo recibe `tarea.completada` y `tarea.fallida`. Los eventos `tarea.creada` y `tarea.procesando` van solo a notificaciones y audit.

### ¿Cómo sé qué binding tiene cada cola?

En http://localhost:15672 → Queues → (selecciona cola) → Bindings
