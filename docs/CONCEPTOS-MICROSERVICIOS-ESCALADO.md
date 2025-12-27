# Conceptos Enterprise: Microservicios y Escalado Horizontal con RabbitMQ

> Documento de referencia para implementación de arquitecturas desacopladas y escalables con mensajería.

---

## Tabla de Contenidos

1. [El Problema que Resolvemos](#el-problema-que-resolvemos)
2. [Arquitectura de Microservicios con RabbitMQ](#arquitectura-de-microservicios-con-rabbitmq)
3. [Desacoplamiento: El Concepto Clave](#desacoplamiento-el-concepto-clave)
4. [Patrón Store and Forward](#patrón-store-and-forward)
5. [Competing Consumers: Escalado Horizontal](#competing-consumers-escalado-horizontal)
6. [Prefetch (QoS): Control de Distribución](#prefetch-qos-control-de-distribución)
7. [Identificación de Instancias](#identificación-de-instancias)
8. [Escalado Dinámico](#escalado-dinámico)
9. [Patrones Enterprise Implementados](#patrones-enterprise-implementados)
10. [Casos de Uso Reales](#casos-de-uso-reales)
11. [Configuración por Entorno](#configuración-por-entorno)

---

## El Problema que Resolvemos

### Arquitectura Monolítica Tradicional

```
┌─────────────────────────────────────────────────────────┐
│                      MONOLITO                           │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐ │
│  │  Controller │───►│  Publisher  │───►│  Consumer   │ │
│  └─────────────┘    └─────────────┘    └─────────────┘ │
│         │                                      │        │
│         └──────────────────────────────────────┘        │
│                    Mismo proceso                        │
└─────────────────────────────────────────────────────────┘
```

**Problemas:**
- Si el consumer falla, todo el sistema falla
- No se puede escalar el consumer independientemente
- Deploy requiere parar todo el sistema
- Un bug en el consumer afecta al producer

### Arquitectura con Microservicios y RabbitMQ

```
┌──────────────┐         ┌──────────────┐         ┌──────────────┐
│   PRODUCER   │         │   RABBITMQ   │         │   CONSUMER   │
│  (servicio)  │ ──────► │   (broker)   │ ──────► │  (servicio)  │
│  puerto 8080 │         │  puerto 5672 │         │  puerto 8081 │
└──────────────┘         └──────────────┘         └──────────────┘
     Proceso 1                Proceso 2                Proceso 3
```

**Beneficios:**
- Cada servicio puede fallar independientemente
- Escalado independiente de cada componente
- Deploy sin downtime (rolling updates)
- Tecnologías diferentes por servicio si es necesario

---

## Arquitectura de Microservicios con RabbitMQ

### Estructura del Proyecto

```
proyecto/
├── pom.xml                     ← POM padre (multi-módulo Maven)
├── docker-compose.yml          ← Orquestación de contenedores
├── common/                     ← Módulo compartido
│   ├── pom.xml
│   └── src/main/java/
│       ├── dto/Tarea.java              ← DTOs compartidos
│       └── config/RabbitConstants.java ← Constantes de colas
├── producer/                   ← Microservicio Producer
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/main/java/
│       ├── ProducerApplication.java
│       ├── config/RabbitConfig.java
│       ├── controller/TareaController.java
│       └── publisher/TareaPublisher.java
└── consumer/                   ← Microservicio Consumer
    ├── pom.xml
    ├── Dockerfile
    └── src/main/java/
        ├── ConsumerApplication.java
        ├── config/RabbitConfig.java
        └── listener/TareaListener.java
```

### Por Qué un Módulo Common

```java
// common/src/main/java/.../dto/Tarea.java
public record Tarea(
    String id,
    String descripcion,
    Instant createdAt
) {}

// common/src/main/java/.../config/RabbitConstants.java
public final class RabbitConstants {
    public static final String TAREAS_QUEUE = "tareas.queue";
    public static final String TAREAS_DLQ = "tareas.queue.dlq";
    public static final String TAREAS_DLX = "tareas.exchange.dlx";
}
```

**Razones:**
1. **Contrato compartido**: Producer y Consumer usan el mismo DTO
2. **Consistencia**: Mismos nombres de colas en ambos servicios
3. **Evitar duplicación**: Cambios en un solo lugar
4. **Versionado**: El módulo common puede versionarse

---

## Desacoplamiento: El Concepto Clave

### Qué Significa Desacoplamiento

| Aspecto | Acoplado (Monolito) | Desacoplado (Microservicios) |
|---------|---------------------|------------------------------|
| **Temporal** | Producer espera respuesta del Consumer | Producer envía y olvida |
| **Disponibilidad** | Consumer debe estar online | Consumer puede estar caído |
| **Escalado** | Todo escala junto | Cada servicio escala independiente |
| **Deploy** | Deploy único | Deploy independiente |
| **Tecnología** | Misma tecnología | Pueden diferir |

### Demostración Práctica del Desacoplamiento

```
ESCENARIO: Consumer está caído

12:26:08  Producer → Tarea 1 encolada     ┐
12:26:12  Producer → Tarea 2 encolada     ├── Consumer PARADO
12:26:15  Producer → Tarea 3 encolada     ┘

          [3 mensajes esperando en cola]

12:27:21  Consumer arranca → procesa las 3 tareas inmediatamente
```

**El Producer no sabe ni le importa si el Consumer está online.**

### Código del Publisher (Fire and Forget)

```java
@Service
public class TareaPublisher {

    private final RabbitTemplate rabbitTemplate;

    public void publish(Tarea tarea) {
        // Envía y olvida - no espera respuesta
        rabbitTemplate.convertAndSend(RabbitConstants.TAREAS_QUEUE, tarea);
        // El método retorna inmediatamente
    }
}
```

---

## Patrón Store and Forward

### Concepto

RabbitMQ actúa como un **buffer intermedio** que almacena mensajes hasta que pueden ser procesados.

```
┌──────────────────────────────────────────────────────────────────┐
│                       STORE AND FORWARD                          │
│                                                                  │
│  Producer ───► [Cola: almacena] ───► Consumer (cuando pueda)    │
│                      │                                           │
│                      ▼                                           │
│              Mensajes persistentes                               │
│              Sobreviven reinicios                                │
│              Orden FIFO garantizado                              │
└──────────────────────────────────────────────────────────────────┘
```

### Beneficios en Producción

| Escenario | Sin RabbitMQ | Con RabbitMQ |
|-----------|--------------|--------------|
| Consumer se cae | Peticiones fallan, datos perdidos | Mensajes esperan en cola |
| Pico de tráfico | Consumer saturado, timeouts | Cola absorbe el pico |
| Deploy del Consumer | Downtime, errores 500 | Zero downtime |
| Mantenimiento | Coordinar parada | Parar consumer sin afectar producer |

### Configuración de Persistencia

```java
@Bean
public Queue tareasQueue() {
    return QueueBuilder
            .durable(TAREAS_QUEUE)  // Sobrevive reinicios de RabbitMQ
            .withArgument("x-dead-letter-exchange", TAREAS_DLX)
            .build();
}
```

---

## Competing Consumers: Escalado Horizontal

### El Patrón

Múltiples instancias del mismo consumer compiten por procesar mensajes de la misma cola.

```
                              ┌─► [Consumer 1] ─► procesa
                              │
[Producer] ─► RabbitMQ ───────┼─► [Consumer 2] ─► procesa
              (round-robin)   │
                              └─► [Consumer 3] ─► procesa
```

### Distribución Round-Robin

RabbitMQ distribuye mensajes de forma equitativa:

```
Tarea 1  → Consumer 1
Tarea 2  → Consumer 2
Tarea 3  → Consumer 3
Tarea 4  → Consumer 1  ← Vuelve al primero
Tarea 5  → Consumer 2
Tarea 6  → Consumer 3
...
```

### Ejemplo Real de Logs

```
demo-consumer-1  | [b04634e031f6] >>> Recibida tarea: xxx - Tarea 1
demo-consumer-2  | [002910856ef2] >>> Recibida tarea: yyy - Tarea 2
demo-consumer-3  | [fc7412afb92f] >>> Recibida tarea: zzz - Tarea 3
demo-consumer-1  | [b04634e031f6] >>> Recibida tarea: aaa - Tarea 4
demo-consumer-2  | [002910856ef2] >>> Recibida tarea: bbb - Tarea 5
demo-consumer-3  | [fc7412afb92f] >>> Recibida tarea: ccc - Tarea 6
```

### Por Qué Funciona

1. Cada consumer se **suscribe** a la misma cola
2. RabbitMQ mantiene un **puntero** por consumer
3. Al entregar un mensaje, avanza al siguiente consumer
4. Si un consumer está ocupado, salta al siguiente disponible

---

## Prefetch (QoS): Control de Distribución

### Qué es Prefetch

El `prefetch` controla cuántos mensajes puede tener un consumer **en vuelo** (entregados pero sin ACK).

```
prefetch = 1:
  RabbitMQ → entrega 1 mensaje → espera ACK → entrega siguiente

prefetch = 10:
  RabbitMQ → entrega 10 mensajes de golpe → espera ACKs
```

### Impacto en la Distribución

| Prefetch | Distribución | Throughput | Caso de uso |
|----------|--------------|------------|-------------|
| 1 | Muy justa (round-robin estricto) | Bajo | Tareas lentas (>1s) |
| 10-50 | Balanceada | Medio | Tareas normales |
| 100+ | Desigual (acaparamiento) | Alto | Tareas muy rápidas (<10ms) |

### Visualización

```
prefetch = 1:
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ Consumer 1  │     │ Consumer 2  │     │ Consumer 3  │
│ [1 mensaje] │     │ [1 mensaje] │     │ [1 mensaje] │
└─────────────┘     └─────────────┘     └─────────────┘
      │                   │                   │
      ▼                   ▼                   ▼
   procesa             procesa             procesa
      │                   │                   │
      ▼                   ▼                   ▼
     ACK                 ACK                 ACK
      │                   │                   │
      ▼                   ▼                   ▼
[siguiente msg]     [siguiente msg]     [siguiente msg]


prefetch = 10 (problema):
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ Consumer 1  │     │ Consumer 2  │     │ Consumer 3  │
│ [10 msgs]   │     │ [10 msgs]   │     │ [0 msgs]    │ ← ¡Desigual!
└─────────────┘     └─────────────┘     └─────────────┘
```

### Configuración

```yaml
# application.yml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: ${RABBITMQ_PREFETCH:1}
```

---

## Identificación de Instancias

### Por Qué es Importante

Con múltiples consumers idénticos, necesitas saber **cuál procesó cada mensaje** para:
- Debugging
- Monitorización
- Auditoría
- Detección de problemas

### Implementación

```java
@Component
@Slf4j
public class TareaListener {

    @Value("${app.instance-id:unknown}")
    private String instanceId;

    @RabbitListener(queues = RabbitConstants.TAREAS_QUEUE)
    public void consume(Tarea tarea) {
        log.info("[{}] >>> Recibida tarea: {} - {}",
                instanceId, tarea.id(), tarea.descripcion());

        // Procesar...

        log.info("[{}] <<< Tarea procesada: {}",
                instanceId, tarea.id());
    }
}
```

### Configuración

```yaml
# application.yml
app:
  # En Docker, HOSTNAME es el ID del contenedor (ej: b04634e031f6)
  instance-id: ${HOSTNAME:local}
```

### Resultado en Logs

```
[b04634e031f6] >>> Recibida tarea: xxx - Tarea 1
[002910856ef2] >>> Recibida tarea: yyy - Tarea 2
[fc7412afb92f] >>> Recibida tarea: zzz - Tarea 3
```

---

## Escalado Dinámico

### Escalar Hacia Arriba

```bash
# De 1 a 3 consumers
docker compose up -d --scale consumer=3

# De 3 a 5 consumers
docker compose up -d --scale consumer=5
```

**Sin pérdida de mensajes**: Los nuevos consumers se unen y empiezan a recibir mensajes inmediatamente.

### Escalar Hacia Abajo

```bash
# De 5 a 2 consumers
docker compose up -d --scale consumer=2
```

**Sin pérdida de mensajes**: Los mensajes que estaban procesando los consumers eliminados:
- Si ya enviaron ACK → procesados
- Si no enviaron ACK → vuelven a la cola para otros consumers

### Configuración Docker Compose

```yaml
services:
  consumer:
    build: ./consumer
    # SIN container_name para permitir réplicas
    # SIN ports fijos (no necesarios para consumers)
    environment:
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      rabbitmq:
        condition: service_healthy
    deploy:
      replicas: 1  # Valor por defecto, override con --scale
```

---

## Patrones Enterprise Implementados

| Patrón | Descripción | Implementación |
|--------|-------------|----------------|
| **Competing Consumers** | Múltiples consumers procesan la misma cola | `--scale consumer=N` |
| **Store and Forward** | Broker almacena mensajes hasta ser procesados | Cola durable |
| **Fire and Forget** | Producer envía sin esperar respuesta | `rabbitTemplate.convertAndSend()` |
| **Message Broker** | Intermediario que desacopla servicios | RabbitMQ |
| **Load Leveling** | Cola absorbe picos de tráfico | Mensajes se acumulan en cola |
| **Horizontal Scaling** | Añadir instancias para más capacidad | Docker `--scale` |

### Universalidad

Estos patrones se usan en:
- **Amazon SQS**: Competing Consumers nativo
- **Azure Service Bus**: Partitioned Queues
- **Google Pub/Sub**: Multiple Subscribers
- **Apache Kafka**: Consumer Groups

---

## Casos de Uso Reales

### 1. E-commerce: Procesamiento de Pedidos

```
                              ┌─► [Order Processor 1] ─► DB
[Checkout API] ─► RabbitMQ ───┼─► [Order Processor 2] ─► DB
                              └─► [Order Processor 3] ─► DB
```

- **Pico Black Friday**: Escalar a 10 processors
- **Día normal**: 2 processors
- **Mantenimiento**: 1 processor mientras actualizas los otros

### 2. Procesamiento de Imágenes

```
                              ┌─► [Image Worker 1] ─► S3
[Upload API] ─► RabbitMQ ─────┼─► [Image Worker 2] ─► S3
                              └─► [Image Worker 3] ─► S3
```

- Cada worker procesa una imagen (resize, compress, etc.)
- Prefetch=1 porque cada tarea es lenta (segundos)
- Escalado basado en cola: si > 100 mensajes, añadir worker

### 3. Envío de Notificaciones

```
                              ┌─► [Notifier 1] ─► Email/Push
[Events API] ─► RabbitMQ ─────┼─► [Notifier 2] ─► Email/Push
                              └─► [Notifier 3] ─► Email/Push
```

- Rate limiting por instancia
- Si un proveedor falla, los mensajes esperan
- Prefetch=10 porque las notificaciones son rápidas

### 4. ETL / Data Pipeline

```
                              ┌─► [ETL Worker 1] ─► Data Warehouse
[Data Source] ─► RabbitMQ ────┼─► [ETL Worker 2] ─► Data Warehouse
                              └─► [ETL Worker 3] ─► Data Warehouse
```

- Procesamiento batch nocturno: 10 workers
- Procesamiento diurno: 2 workers
- Sin pérdida de datos aunque un worker falle

---

## Configuración por Entorno

### Desarrollo Local

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 1

app:
  instance-id: local-dev
```

```bash
# Un solo consumer para debugging
docker compose up
```

### Staging / QA

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 5

app:
  instance-id: ${HOSTNAME}
```

```bash
# 2-3 consumers para simular producción
docker compose up --scale consumer=3
```

### Producción

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: ${RABBITMQ_PREFETCH:10}

app:
  instance-id: ${HOSTNAME}
```

```bash
# Escalado basado en carga
# Kubernetes HPA o similar
```

---

## Métricas Clave para Monitorizar

| Métrica | Significado | Acción |
|---------|-------------|--------|
| **Queue depth** | Mensajes esperando | Si crece → escalar |
| **Consumer count** | Instancias conectadas | Verificar todas healthy |
| **Message rate** | Mensajes/segundo | Capacity planning |
| **Ack rate** | Procesamiento/segundo | Performance del consumer |
| **Unacked messages** | En proceso ahora | Si crece → consumer lento |

### Dónde Ver

- **RabbitMQ Management UI**: http://localhost:15672
  - Overview → Message rates
  - Queues → Queue depth, consumers
  - Connections → Instances conectadas

---

## Resumen: ¿Por Qué Esto Es Enterprise-Grade?

1. **Resiliencia**: Servicios pueden fallar sin perder mensajes
2. **Escalabilidad**: Añadir/quitar consumers sin downtime
3. **Desacoplamiento**: Producer y Consumer evolucionan independientemente
4. **Observabilidad**: Instance-id en logs, métricas en Management UI
5. **Flexibilidad**: Prefetch ajustable según caso de uso
6. **Zero Downtime**: Deploy rolling sin pérdida de mensajes

---

## Referencias

- [RabbitMQ Tutorials - Work Queues](https://www.rabbitmq.com/tutorials/tutorial-two-python.html)
- [Enterprise Integration Patterns - Competing Consumers](https://www.enterpriseintegrationpatterns.com/CompetingConsumers.html)
- [Spring AMQP - Listener Container](https://docs.spring.io/spring-amqp/reference/amqp/containerAttributes.html)
- [Docker Compose - Scale](https://docs.docker.com/compose/compose-file/deploy/#replicas)

---

> **Nota**: Este documento complementa las implementaciones prácticas en las ramas `fase-3-microservices` y `fase-4-scaling` del proyecto POC RabbitMQ.
