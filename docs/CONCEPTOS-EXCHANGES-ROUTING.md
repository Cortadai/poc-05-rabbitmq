# Conceptos: Exchanges y Routing en RabbitMQ

## Resumen Ejecutivo

Los **Exchanges** son el cerebro de enrutamiento de RabbitMQ. Reciben mensajes de los producers y los distribuyen a las colas según reglas de **routing**. El **Topic Exchange** permite enrutamiento flexible basado en patrones, habilitando arquitecturas event-driven donde múltiples consumidores reaccionan selectivamente a eventos.

---

## 1. Tipos de Exchanges

RabbitMQ ofrece 4 tipos de exchanges, cada uno con su lógica de enrutamiento:

### 1.1 Direct Exchange

**Coincidencia exacta** de routing key.

```
Producer → routing_key="pedido.crear" → Direct Exchange
                                              │
                    ┌─────────────────────────┼─────────────────────────┐
                    │                         │                         │
              binding="pedido.crear"    binding="pedido.pagar"    binding="pedido.enviar"
                    │                         │                         │
                    ▼                         ▼                         ▼
              cola-crear ✓              cola-pagar ✗              cola-enviar ✗
```

**Uso**: Cuando necesitas enrutamiento 1:1 exacto.

### 1.2 Fanout Exchange

**Broadcast** a TODAS las colas conectadas. Ignora routing key.

```
Producer → Fanout Exchange
                  │
        ┌─────────┼─────────┐
        ▼         ▼         ▼
     cola-1 ✓  cola-2 ✓  cola-3 ✓
```

**Uso**: Notificaciones globales, invalidación de cachés.

### 1.3 Topic Exchange

**Patrones con wildcards** `*` y `#`.

```
Producer → routing_key="orden.pago.completado" → Topic Exchange
                                                       │
                    ┌──────────────────────────────────┼──────────────────────────────────┐
                    │                                  │                                  │
              binding="orden.*.*"              binding="orden.pago.#"            binding="*.*.completado"
                    │                                  │                                  │
                    ▼                                  ▼                                  ▼
              cola-ordenes ✓                   cola-pagos ✓                      cola-completados ✓
```

**Uso**: Sistemas event-driven con suscripción selectiva.

### 1.4 Headers Exchange

Enruta por **headers del mensaje**, no por routing key.

```
Producer → headers={tipo:"urgente", region:"EU"} → Headers Exchange
                                                          │
                                          x-match="all" (tipo=urgente AND region=EU)
                                                          │
                                                          ▼
                                                    cola-urgentes-eu ✓
```

**Uso**: Enrutamiento complejo basado en metadatos.

---

## 2. Topic Exchange en Profundidad

### 2.1 Wildcards

| Wildcard | Significado | Ejemplo de Routing Key |
|----------|-------------|------------------------|
| `*` | Exactamente **UNA** palabra | `orden.*` matchea `orden.creada`, NO `orden.pago.ok` |
| `#` | **Cero o más** palabras | `orden.#` matchea `orden`, `orden.creada`, `orden.pago.completado` |

### 2.2 Ejemplos de Patrones

```
Routing Key: "orden.pago.completado"

Binding Pattern        ¿Match?   Razón
─────────────────────────────────────────────────────────
orden.pago.completado    ✓       Coincidencia exacta
orden.*.*                ✓       3 palabras, 3 posiciones
orden.*.completado       ✓       pago matchea *
orden.#                  ✓       # matchea "pago.completado"
*.pago.*                 ✓       orden matchea *, completado matchea *
#.completado             ✓       # matchea "orden.pago"
orden.pago               ✗       Faltan palabras
orden.*                  ✗       Solo 2 posiciones, hay 3 palabras
*.completado             ✗       Solo 2 posiciones, hay 3 palabras
```

### 2.3 Diseño de Routing Keys

**Convención recomendada**: `<entidad>.<acción>` o `<entidad>.<subentidad>.<acción>`

```
# Ejemplos bien diseñados
usuario.registrado
usuario.verificado
usuario.eliminado

pedido.creado
pedido.pago.iniciado
pedido.pago.completado
pedido.pago.fallido
pedido.enviado
pedido.entregado

inventario.stock.bajo
inventario.stock.agotado
inventario.reposicion.solicitada
```

---

## 3. Implementación en Spring Boot

### 3.1 Declaración del Exchange

```java
@Bean
public TopicExchange eventosExchange() {
    return new TopicExchange("eventos.exchange");
}
```

### 3.2 Declaración de Colas

```java
@Bean
public Queue notificacionesQueue() {
    return QueueBuilder.durable("notificaciones.queue").build();
}

@Bean
public Queue auditQueue() {
    return QueueBuilder.durable("audit.queue").build();
}

@Bean
public Queue metricasQueue() {
    return QueueBuilder.durable("metricas.queue").build();
}
```

### 3.3 Bindings (La Magia del Routing)

```java
// Notificaciones: recibe todos los eventos de un nivel
@Bean
public Binding notificacionesBinding(Queue notificacionesQueue,
                                      TopicExchange exchange) {
    return BindingBuilder
            .bind(notificacionesQueue)
            .to(exchange)
            .with("tarea.*");  // tarea.creada, tarea.completada, etc.
}

// Audit: recibe absolutamente todo
@Bean
public Binding auditBinding(Queue auditQueue, TopicExchange exchange) {
    return BindingBuilder
            .bind(auditQueue)
            .to(exchange)
            .with("tarea.#");  // Cualquier cosa que empiece con "tarea."
}

// Métricas: solo eventos de finalización
@Bean
public Binding metricasCompletadaBinding(Queue metricasQueue,
                                          TopicExchange exchange) {
    return BindingBuilder
            .bind(metricasQueue)
            .to(exchange)
            .with("tarea.completada");
}

@Bean
public Binding metricasFallidaBinding(Queue metricasQueue,
                                       TopicExchange exchange) {
    return BindingBuilder
            .bind(metricasQueue)
            .to(exchange)
            .with("tarea.fallida");
}
```

### 3.4 Publicación con Routing Key

```java
@Service
public class EventPublisher {

    private final RabbitTemplate rabbitTemplate;

    public void publish(TareaEvent event) {
        String routingKey = event.getRoutingKey(); // "tarea.creada", etc.

        rabbitTemplate.convertAndSend(
            "eventos.exchange",  // Exchange
            routingKey,          // Routing key dinámica
            event                // Payload
        );
    }
}
```

### 3.5 Consumidores Especializados

```java
@Component
public class NotificacionesListener {

    @RabbitListener(queues = "notificaciones.queue")
    public void onEvento(TareaEvent event) {
        // Recibe TODOS los eventos (tarea.*)
        switch (event.evento()) {
            case CREADA -> enviarEmailBienvenida(event);
            case COMPLETADA -> enviarPushNotification(event);
            case FALLIDA -> alertarAdmin(event);
        }
    }
}

@Component
public class MetricasListener {

    @RabbitListener(queues = "metricas.queue")
    public void onFinalizacion(TareaEvent event) {
        // Solo recibe COMPLETADA y FALLIDA
        if (event.evento() == COMPLETADA) {
            contadorExitos.increment();
        } else {
            contadorFallos.increment();
            if (tasaError() > 0.05) {
                dispararAlerta();
            }
        }
    }
}
```

---

## 4. Patrones Arquitectónicos

### 4.1 Event-Driven Architecture (EDA)

```
┌─────────────────────────────────────────────────────────────────────┐
│                     EVENT-DRIVEN ARCHITECTURE                        │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   ┌──────────────┐                      ┌──────────────────────┐    │
│   │   Servicio   │  evento.ocurrido     │                      │    │
│   │   Emisor     │ ───────────────────► │    Topic Exchange    │    │
│   └──────────────┘                      │                      │    │
│                                         └──────────┬───────────┘    │
│                                                    │                 │
│                    ┌───────────────────────────────┼─────────┐      │
│                    │                               │         │      │
│                    ▼                               ▼         ▼      │
│             ┌────────────┐                  ┌──────────┐ ┌───────┐  │
│             │ Servicio A │                  │Servicio B│ │  ...  │  │
│             │ (evento.*) │                  │(evento.#)│ │       │  │
│             └────────────┘                  └──────────┘ └───────┘  │
│                                                                      │
│   Características:                                                   │
│   • Desacoplamiento total entre servicios                           │
│   • Escalabilidad independiente                                     │
│   • Nuevos consumidores sin modificar emisores                      │
│   • Tolerancia a fallos (mensajes persistentes)                     │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### 4.2 CQRS (Command Query Responsibility Segregation)

```
┌─────────────────────────────────────────────────────────────────────┐
│                              CQRS                                    │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   WRITE SIDE                           READ SIDE                     │
│   ──────────                           ─────────                     │
│   ┌──────────┐     eventos.*           ┌─────────────────────────┐  │
│   │ Comandos │ ──────────────────────► │     Topic Exchange      │  │
│   │ (CREATE, │                         └───────────┬─────────────┘  │
│   │  UPDATE) │                                     │                 │
│   └──────────┘                    ┌────────────────┼────────────┐   │
│        │                          │                │            │   │
│        ▼                          ▼                ▼            ▼   │
│   ┌──────────┐              ┌──────────┐    ┌──────────┐  ┌───────┐│
│   │   DB     │              │ Vista 1  │    │ Vista 2  │  │ Cache ││
│   │ Maestra  │              │ (lista)  │    │ (stats)  │  │       ││
│   └──────────┘              └──────────┘    └──────────┘  └───────┘│
│                                                                      │
│   Beneficios:                                                        │
│   • Optimización independiente de lecturas/escrituras               │
│   • Múltiples proyecciones del mismo dato                           │
│   • Escalado diferenciado                                           │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### 4.3 Saga Pattern (Transacciones Distribuidas)

```
┌─────────────────────────────────────────────────────────────────────┐
│                           SAGA PATTERN                               │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   Pedido creado                                                      │
│        │                                                             │
│        ▼                                                             │
│   ┌─────────────────┐   pedido.creado    ┌───────────────────────┐  │
│   │ PedidoService   │ ─────────────────► │    Topic Exchange     │  │
│   └─────────────────┘                    └───────────┬───────────┘  │
│                                                      │               │
│                          ┌───────────────────────────┼───────────┐  │
│                          │                           │           │  │
│                          ▼                           ▼           ▼  │
│                   ┌─────────────┐           ┌───────────┐ ┌───────┐ │
│                   │ Inventario  │           │  Pagos    │ │Envíos │ │
│                   │ pedido.*    │           │ pedido.*  │ │pedido*│ │
│                   └──────┬──────┘           └─────┬─────┘ └───┬───┘ │
│                          │                        │           │     │
│                          ▼                        ▼           ▼     │
│                   inventario.reservado     pago.procesado  ...      │
│                          │                        │                 │
│                          └────────────────────────┘                 │
│                                      │                              │
│                                      ▼                              │
│                              [Saga Completada]                      │
│                                      o                              │
│                              [Compensación si falla]                │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 5. Casos de Uso Enterprise

### 5.1 E-Commerce

```
Routing Keys:
─────────────
pedido.creado
pedido.pago.iniciado
pedido.pago.completado
pedido.pago.fallido
pedido.preparacion.iniciada
pedido.enviado
pedido.entregado
pedido.devuelto

Consumers:
──────────
• InventarioService   → pedido.creado (reservar stock)
• PagosService        → pedido.pago.* (procesar pagos)
• AlmacenService      → pedido.pago.completado (preparar envío)
• EnviosService       → pedido.preparacion.* (coordinar logística)
• NotificacionService → pedido.# (emails al cliente)
• AnalyticsService    → pedido.# (métricas de negocio)
• FraudeService       → pedido.pago.* (detección de fraude)
```

### 5.2 Banca / Fintech

```
Routing Keys:
─────────────
transaccion.iniciada
transaccion.validada
transaccion.aprobada
transaccion.rechazada
transaccion.completada
cuenta.saldo.actualizado
alerta.fraude.detectado

Consumers:
──────────
• AntiFraudeService   → transaccion.iniciada (análisis ML)
• LimitesService      → transaccion.validada (verificar límites)
• CoreBancario        → transaccion.aprobada (ejecutar)
• AuditService        → transaccion.# (compliance, SOX)
• NotificacionService → transaccion.completada, alerta.# (SMS/Push)
• ReportingService    → transaccion.# (reportes regulatorios)
```

### 5.3 IoT / Telemetría

```
Routing Keys:
─────────────
sensor.temperatura.lectura
sensor.temperatura.alerta
sensor.humedad.lectura
sensor.presion.critico
dispositivo.conectado
dispositivo.desconectado
dispositivo.bateria.baja

Consumers:
──────────
• TimeSeriesDB        → sensor.*.lectura (almacenar métricas)
• AlertasService      → sensor.*.alerta, sensor.*.critico
• DashboardService    → sensor.# (actualizar UI en tiempo real)
• MantenimientoServ   → dispositivo.bateria.*, dispositivo.desconectado
• AnalyticsService    → sensor.# (predicción de fallos)
```

### 5.4 Healthcare

```
Routing Keys:
─────────────
paciente.ingresado
paciente.alta
cita.programada
cita.confirmada
cita.cancelada
resultado.laboratorio.disponible
resultado.laboratorio.critico
medicacion.administrada
alerta.vital.critica

Consumers:
──────────
• HistoriaClinica     → paciente.#, resultado.# (actualizar expediente)
• NotificacionService → cita.*, resultado.*.disponible
• AlertasMedicas      → resultado.*.critico, alerta.vital.critica
• Facturacion         → paciente.alta, medicacion.administrada
• AuditService        → *.# (HIPAA compliance)
• AnalyticsService    → *.# (epidemiología, recursos)
```

---

## 6. Mejores Prácticas

### 6.1 Diseño de Routing Keys

```
✓ BIEN
──────
usuario.registrado           # Verbo en pasado = evento consumado
pedido.pago.completado       # Jerarquía clara
inventario.stock.bajo        # Descriptivo

✗ MAL
─────
crear_usuario               # Verbo imperativo = comando, no evento
pedidoPagoCompletado        # Sin separadores
data                        # Demasiado genérico
```

### 6.2 Granularidad de Bindings

```
✓ Específico cuando sea posible
────────────────────────────────
• metricas.queue → pedido.completado, pedido.cancelado
  (Solo lo que necesita)

✗ Evitar catch-all innecesarios
────────────────────────────────
• servicio.queue → #
  (Recibe TODO, difícil de mantener)
```

### 6.3 Versionado de Eventos

```java
// Opción 1: En routing key
"pedido.v2.creado"

// Opción 2: En headers del mensaje
MessageProperties props = new MessageProperties();
props.setHeader("event-version", "2.0");

// Opción 3: En el payload
{
  "eventVersion": "2.0",
  "eventType": "pedido.creado",
  "payload": { ... }
}
```

### 6.4 Idempotencia

```java
@RabbitListener(queues = "ordenes.queue")
public void procesarOrden(OrdenEvent event) {
    // Siempre verificar si ya se procesó
    if (ordenRepository.existsByEventId(event.eventId())) {
        log.info("Evento ya procesado: {}", event.eventId());
        return;
    }

    // Procesar y guardar eventId
    procesarNuevaOrden(event);
    ordenRepository.marcarProcesado(event.eventId());
}
```

---

## 7. Monitoreo y Observabilidad

### 7.1 Métricas Clave

| Métrica | Qué indica | Alerta si... |
|---------|------------|--------------|
| Messages Published/s | Throughput de entrada | < umbral esperado |
| Messages Delivered/s | Throughput de salida | < published (acumulación) |
| Queue Depth | Mensajes pendientes | > umbral (backpressure) |
| Consumer Utilization | % tiempo consumiendo | < 50% (sobre-provisionado) |
| Unacked Messages | En proceso | Crece sin bajar |

### 7.2 En RabbitMQ Management UI

```
http://localhost:15672

→ Exchanges → [tu-exchange] → Message rates (in/out)
→ Queues → [tu-cola] →
    • Ready: mensajes esperando
    • Unacked: en proceso
    • Total: ready + unacked
→ Queues → [tu-cola] → Bindings (ver patrones)
```

---

## 8. Comparativa: ¿Cuándo usar cada Exchange?

| Necesidad | Exchange | Ejemplo |
|-----------|----------|---------|
| Enrutamiento exacto 1:1 | Direct | Cola de trabajo específica |
| Broadcast a todos | Fanout | Invalidar cachés globales |
| Suscripción selectiva por patrón | **Topic** | Event-driven architecture |
| Enrutamiento por metadatos | Headers | Multi-tenant por región |

---

## 9. Resumen

```
┌─────────────────────────────────────────────────────────────────────┐
│                    TOPIC EXCHANGE EN ACCIÓN                          │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   1. Producer publica con routing key semántica                     │
│      └─► rabbitTemplate.convertAndSend(exchange, "tarea.completada")│
│                                                                      │
│   2. Topic Exchange evalúa bindings                                 │
│      └─► "tarea.*" ¿matchea "tarea.completada"? → SÍ                │
│      └─► "tarea.#" ¿matchea "tarea.completada"? → SÍ                │
│      └─► "tarea.fallida" ¿matchea "tarea.completada"? → NO          │
│                                                                      │
│   3. Mensaje se copia a colas que matchean                          │
│      └─► notificaciones.queue ✓                                     │
│      └─► audit.queue ✓                                              │
│      └─► metricas.queue (solo si es completada/fallida) ✓           │
│                                                                      │
│   4. Cada consumer procesa independientemente                       │
│      └─► NotificacionesListener: envía email                        │
│      └─► AuditListener: guarda log                                  │
│      └─► MetricasListener: incrementa contador                      │
│                                                                      │
│   RESULTADO: Desacoplamiento + Especialización + Escalabilidad      │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Referencias

- [RabbitMQ Tutorials - Topic Exchange](https://www.rabbitmq.com/tutorials/tutorial-five-java.html)
- [Spring AMQP Reference](https://docs.spring.io/spring-amqp/docs/current/reference/html/)
- [Enterprise Integration Patterns](https://www.enterpriseintegrationpatterns.com/)
- [Event-Driven Architecture](https://martinfowler.com/articles/201701-event-driven.html)
