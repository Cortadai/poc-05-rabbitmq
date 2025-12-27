# Conceptos Enterprise: Dead Letter Queue y Retry Patterns

> Documento de referencia para implementación de patrones de mensajería resiliente en sistemas distribuidos.

---

## Tabla de Contenidos

1. [El Problema que Resolvemos](#el-problema-que-resolvemos)
2. [Arquitectura DLQ](#arquitectura-dlq)
3. [Componentes Clave](#componentes-clave)
4. [Spring Retry con Exponential Backoff](#spring-retry-con-exponential-backoff)
5. [El Header x-death](#el-header-x-death)
6. [Patrones Enterprise Implementados](#patrones-enterprise-implementados)
7. [Manejo de DLQ en Producción](#manejo-de-dlq-en-producción)
8. [Clasificación de Errores](#clasificación-de-errores)
9. [Configuración por Entorno](#configuración-por-entorno)
10. [Casos de Uso Reales](#casos-de-uso-reales)

---

## El Problema que Resolvemos

En sistemas distribuidos, los mensajes pueden fallar por múltiples razones:

- **Servicio externo no disponible** (base de datos, API de terceros)
- **Error de validación** en los datos
- **Bug en el código** del consumer
- **Timeout de red**

### Sin DLQ
El mensaje se pierde o queda en un loop infinito de reintentos, bloqueando la cola.

### Con DLQ
Los mensajes "problemáticos" se apartan para análisis sin bloquear el flujo principal.

---

## Arquitectura DLQ

```
                                    ┌─────────────────┐
                                    │   Producer      │
                                    │ (TareaPublisher)│
                                    └────────┬────────┘
                                             │
                                             ▼
                                    ┌─────────────────┐
                                    │  tareas.queue   │
                                    │   (cola main)   │
                                    └────────┬────────┘
                                             │
                                             ▼
                                    ┌─────────────────┐
                                    │  TareaConsumer  │
                                    │  + RetryTemplate│
                                    └────────┬────────┘
                                             │
                         ┌───────────────────┴───────────────────┐
                         │                                       │
                    ✅ ÉXITO                               ❌ FALLO
                         │                                       │
                         ▼                                       ▼
                ┌─────────────────┐                    ┌─────────────────┐
                │    Procesado    │                    │  Retry 1 (1s)   │
                │   correctamente │                    └────────┬────────┘
                └─────────────────┘                             │
                                                          ❌ FALLO
                                                               │
                                                               ▼
                                                    ┌─────────────────┐
                                                    │  Retry 2 (2s)   │
                                                    └────────┬────────┘
                                                             │
                                                        ❌ FALLO
                                                             │
                                                             ▼
                                                    ┌─────────────────┐
                                                    │  Retry 3 (4s)   │
                                                    └────────┬────────┘
                                                             │
                                                        ❌ FALLO
                                                             │
                                                             ▼
                                              ┌──────────────────────────┐
                                              │   tareas.exchange.dlx    │
                                              │   (Dead Letter Exchange) │
                                              └────────────┬─────────────┘
                                                           │
                                                           ▼
                                              ┌──────────────────────────┐
                                              │    tareas.queue.dlq      │
                                              │   (Dead Letter Queue)    │
                                              └────────────┬─────────────┘
                                                           │
                                                           ▼
                                              ┌──────────────────────────┐
                                              │      DlqConsumer         │
                                              │  (logging, alertas, BD)  │
                                              └──────────────────────────┘
```

---

## Componentes Clave

### 1. Dead Letter Exchange (DLX)

```java
@Bean
public DirectExchange deadLetterExchange() {
    return new DirectExchange(TAREAS_DLX);
}
```

**Qué es**: Un exchange especial que recibe mensajes "muertos".

**Por qué un Exchange y no directo a cola**: Flexibilidad. Podrías enrutar mensajes fallidos a diferentes colas según criterios (routing keys):

- `dlq.criticos` → alertas inmediatas
- `dlq.reintentar-manual` → intervención humana
- `dlq.descartar` → logs y métricas solamente

### 2. Dead Letter Queue (DLQ)

```java
@Bean
public Queue deadLetterQueue() {
    return QueueBuilder.durable(TAREAS_DLQ).build();
}
```

**Qué es**: La cola "cementerio" donde terminan los mensajes que no pudieron procesarse.

**Características críticas**:
- Es **durable**: sobrevive reinicios de RabbitMQ
- Sin DLX propio: los mensajes aquí no se reenvían a ningún lado
- Los mensajes contienen **metadata** (x-death headers) con información del fallo

### 3. Configuración de la Cola Principal con DLX

```java
@Bean
public Queue tareasQueue() {
    return QueueBuilder.durable(TAREAS_QUEUE)
            .withArgument("x-dead-letter-exchange", TAREAS_DLX)
            .withArgument("x-dead-letter-routing-key", TAREAS_DLQ)
            .build();
}
```

**Qué hace**: Cuando un mensaje es rechazado (NACK sin requeue), RabbitMQ lo envía automáticamente al DLX especificado.

---

## Spring Retry con Exponential Backoff

```java
@Bean
public RetryTemplate retryTemplate() {
    RetryTemplate template = new RetryTemplate();

    // Política de reintentos: máximo N intentos
    SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy();
    retryPolicy.setMaxAttempts(maxAttempts);  // 3

    // Backoff exponencial: espera creciente entre reintentos
    ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
    backOffPolicy.setInitialInterval(initialInterval);  // 1000ms
    backOffPolicy.setMultiplier(multiplier);            // 2.0
    backOffPolicy.setMaxInterval(maxInterval);          // 10000ms

    template.setRetryPolicy(retryPolicy);
    template.setBackOffPolicy(backOffPolicy);
    return template;
}
```

### ¿Por qué Exponential Backoff?

**Escenario real**: Tu consumer llama a una API externa que está caída.

| Estrategia | Comportamiento | Problema |
|------------|----------------|----------|
| Sin retry | Falla inmediato, mensaje a DLQ | Pierdes mensajes por fallos transitorios |
| Retry inmediato | Reintenta al instante 3 veces | Bombardeas al servicio caído |
| Retry lineal (5s fijo) | Espera 5s entre cada intento | No se adapta a la severidad |
| **Exponential backoff** | 1s → 2s → 4s → 8s... | Da tiempo al servicio a recuperarse |

### La Fórmula

```
intervalo = min(initialInterval * (multiplier ^ intento), maxInterval)

Intento 1: 1000ms * 2^0 = 1000ms (1s)
Intento 2: 1000ms * 2^1 = 2000ms (2s)
Intento 3: 1000ms * 2^2 = 4000ms (4s)
...
Intento N: máximo 10000ms (10s) por el cap
```

---

## El Header x-death

Cuando un mensaje llega a la DLQ, RabbitMQ añade el header `x-death`:

```java
var xDeath = (List<Map<String, Object>>) headers.get("x-death");
// Contiene:
// - reason: "rejected" (por qué murió)
// - queue: "tareas.queue" (cola original)
// - count: 1 (veces que ha muerto)
// - time: timestamp del fallo
// - exchange: exchange original
// - routing-keys: routing keys originales
```

**Uso enterprise**: Esta información te permite:
- Auditoría completa del ciclo de vida del mensaje
- Detectar patrones de fallo (¿siempre falla a las 3am?)
- Reprocesamiento inteligente (si ya falló 5 veces, escalar a humano)

---

## Patrones Enterprise Implementados

| Patrón | Descripción | Implementación |
|--------|-------------|----------------|
| **Dead Letter Channel** | Canal separado para mensajes no procesables | DLQ + DLX |
| **Retry Pattern** | Reintentar operaciones fallidas con estrategia | RetryTemplate |
| **Exponential Backoff** | Incrementar delays entre reintentos | ExponentialBackOffPolicy |
| **Poison Message Handling** | Aislar mensajes "venenosos" que bloquean la cola | DLQ con DlqConsumer |
| **Message Metadata** | Preservar contexto del fallo | x-death headers |

### Universalidad del Patrón

Este patrón lo encontrarás en:
- **Amazon SQS**: Dead Letter Queues nativas
- **Azure Service Bus**: Dead Letter mechanism
- **Google Cloud Pub/Sub**: Acknowledgement Deadline
- **Apache Kafka**: Dead Letter Topics

Es un **patrón universal** de mensajería, no específico de RabbitMQ.

---

## Manejo de DLQ en Producción

### Pipeline de Procesamiento

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         DLQ CONSUMER PIPELINE                           │
└─────────────────────────────────────────────────────────────────────────┘

    DLQ Message
         │
         ▼
┌─────────────────┐
│  Clasificar     │ ◄── ¿Qué tipo de error es?
│  el error       │
└────────┬────────┘
         │
         ├─────────────────────┬─────────────────────┬────────────────────┐
         ▼                     ▼                     ▼                    ▼
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│   TRANSITORIO   │  │   PERMANENTE    │  │    POISON       │  │   DESCONOCIDO   │
│                 │  │                 │  │    MESSAGE      │  │                 │
│ - Timeout       │  │ - Datos inválidos│  │ - Bug en código │  │ - Error nuevo   │
│ - Servicio caído│  │ - Recurso no    │  │ - Formato       │  │ - Investigar    │
│ - Rate limit    │  │   existe        │  │   corrupto      │  │                 │
└────────┬────────┘  └────────┬────────┘  └────────┬────────┘  └────────┬────────┘
         │                    │                    │                    │
         ▼                    ▼                    ▼                    ▼
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│ RETRY QUEUE     │  │ NOTIFICAR       │  │ LOG + DESCARTAR │  │ ALERTA CRÍTICA  │
│ (delay 1 hora)  │  │ AL USUARIO      │  │ (con métricas)  │  │ + GUARDAR EN BD │
└─────────────────┘  └─────────────────┘  └─────────────────┘  └─────────────────┘
```

### Arquitectura Completa

```
                                SISTEMA DE PROCESAMIENTO DE DLQ
┌─────────────────────────────────────────────────────────────────────────────────┐
│                                                                                 │
│  ┌─────────────┐                                                                │
│  │   DLQ       │                                                                │
│  │  Consumer   │                                                                │
│  └──────┬──────┘                                                                │
│         │                                                                       │
│         ▼                                                                       │
│  ┌─────────────┐     ┌─────────────────────────────────────────────────────┐   │
│  │  Classify   │────►│                    OUTPUTS                          │   │
│  │   Error     │     │                                                     │   │
│  └─────────────┘     │  ┌─────────────────────────────────────────────┐   │   │
│                      │  │  DATABASE   │   ALERTS    │    METRICS      │   │   │
│                      │  │             │             │                 │   │   │
│                      │  │ - Auditoría │ - Slack     │ - Prometheus    │   │   │
│                      │  │ - Análisis  │ - PagerDuty │ - Grafana       │   │   │
│                      │  │ - Replay    │ - Email     │ - Datadog       │   │   │
│                      │  └─────────────────────────────────────────────┘   │   │
│                      │                                                     │   │
│                      │  ┌─────────────────────────────────────────────┐   │   │
│                      │  │RETRY QUEUE  │  CALLBACK   │   ADMIN UI      │   │   │
│                      │  │  (delayed)  │  (webhook)  │                 │   │   │
│                      │  │             │             │                 │   │   │
│                      │  │ - 1h delay  │ - Notificar │ - Ver mensajes  │   │   │
│                      │  │ - 4h delay  │   origen    │ - Replay manual │   │   │
│                      │  │ - 24h delay │ - Status    │ - Purge         │   │   │
│                      │  └──────┬──────────────────────────────────────┘   │   │
│                      └─────────┼───────────────────────────────────────────┘   │
│                                │                                                │
│                                ▼                                                │
│                      ┌─────────────────┐                                        │
│                      │  COLA ORIGINAL  │◄─── Mensaje vuelve al flujo normal    │
│                      │  (tareas.queue) │                                        │
│                      └─────────────────┘                                        │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## Clasificación de Errores

### Tipos de Error y Estrategia

| Tipo | Ejemplos | Acción | Automatizable |
|------|----------|--------|---------------|
| **TRANSITORIO** | Timeout, servicio caído, rate limit | Reencolar con delay | ✅ Sí |
| **PERMANENTE** | Datos inválidos, recurso no existe | Notificar y descartar | ✅ Sí |
| **POISON MESSAGE** | Bug en código, formato corrupto | Alertar, guardar para debug | ⚠️ Parcial |
| **DESCONOCIDO** | Error nuevo no catalogado | Alta visibilidad, investigar | ❌ Requiere humano |

### Patrones de Identificación

```java
private boolean isTransientError(String error) {
    return error.contains("ConnectException")
        || error.contains("TimeoutException")
        || error.contains("ServiceUnavailable")
        || error.contains("TooManyRequests")
        || error.contains("CircuitBreaker");
}

private boolean isPermanentError(String error) {
    return error.contains("ValidationException")
        || error.contains("ResourceNotFoundException")
        || error.contains("IllegalArgumentException")
        || error.contains("ConstraintViolation");
}

private boolean isPoisonMessage(String error) {
    return error.contains("JsonParseException")
        || error.contains("NullPointerException")
        || error.contains("ClassCastException")
        || error.contains("SerializationException");
}
```

### Distribución Típica en Producción

- **80%** de los mensajes en DLQ se manejan **automáticamente**
- **20%** requieren intervención humana (bugs, errores nuevos, fallos graves)

---

## Configuración por Entorno

### Desarrollo
```yaml
rabbitmq:
  retry:
    max-attempts: 2
    initial-interval: 100    # Rápido para debugging
    multiplier: 1.5
    max-interval: 500
```

### Producción
```yaml
rabbitmq:
  retry:
    max-attempts: 5
    initial-interval: 1000   # 1 segundo
    multiplier: 2.0
    max-interval: 60000      # Máximo 1 minuto
```

### Alta Disponibilidad (servicios críticos)
```yaml
rabbitmq:
  retry:
    max-attempts: 10
    initial-interval: 5000   # 5 segundos
    multiplier: 1.5
    max-interval: 300000     # Máximo 5 minutos
```

---

## Casos de Uso Reales

### 1. E-commerce: Procesamiento de Pedidos

```
Pedido → Cola → Consumer intenta cobrar tarjeta
                    ↓ falla (banco no responde)
                Retry 1 (1s) → falla
                Retry 2 (2s) → falla
                Retry 3 (4s) → falla
                    ↓
                DLQ → Alerta a equipo de operaciones
                      Notificación al cliente: "Estamos procesando tu pedido"
```

### 2. Integración con Terceros

```
Evento → Cola → Consumer llama API de facturación
                    ↓ falla (API caída)
                Retry con backoff...
                    ↓ sigue fallando
                DLQ → Se guarda en BD para reprocesar mañana
                      Métrica: +1 fallo de integración
```

### 3. Procesamiento de Archivos

```
Archivo subido → Cola → Consumer procesa CSV
                    ↓ falla (formato corrupto)
                Retry... (inútil, el archivo está mal)
                    ↓
                DLQ → Email al usuario: "Tu archivo tiene errores en línea 47"
```

---

## Resumen: ¿Por Qué Esto Es Enterprise-Grade?

1. **Resiliencia**: Tu sistema no se cae por fallos transitorios
2. **Observabilidad**: Sabes exactamente qué falló y por qué (x-death)
3. **Recuperabilidad**: Los mensajes fallidos no se pierden, están en la DLQ
4. **Escalabilidad**: El backoff exponencial protege servicios downstream
5. **Desacoplamiento**: El producer no sabe ni le importa si hay reintentos

---

## Referencias

- [RabbitMQ Dead Letter Exchanges](https://www.rabbitmq.com/dlx.html)
- [Spring Retry Documentation](https://docs.spring.io/spring-retry/reference/)
- [Enterprise Integration Patterns - Dead Letter Channel](https://www.enterpriseintegrationpatterns.com/DeadLetterChannel.html)
- [AWS SQS Dead Letter Queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)

---

> **Nota**: Este documento complementa la implementación práctica en la rama `fase-2-dlq-retry` del proyecto POC RabbitMQ.
