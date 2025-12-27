# POC RabbitMQ - Especificación Enterprise

## Objetivo

Aprender RabbitMQ con Spring Boot mediante una POC incremental siguiendo buenas prácticas enterprise. El código resultante sirve como referencia para proyectos profesionales.

---

## Stack Tecnológico

| Tecnología | Versión | Propósito |
|------------|---------|-----------|
| Java | 17+ | LTS, soporte enterprise |
| Spring Boot | 3.2+ | Framework base |
| Spring AMQP | 3.x | Integración con RabbitMQ |
| Spring Retry | 2.x | Manejo de reintentos |
| RabbitMQ | 3.12+ | Message broker |
| Docker | 24+ | Contenedorización |
| Maven | 3.9+ | Gestión de dependencias |
| JUnit 5 | 5.10+ | Testing |
| Testcontainers | 1.19+ | Tests de integración |

---

## Requisitos Previos

### Software necesario
- JDK 17 o superior
- Maven 3.9+
- Docker Desktop (Windows/Mac) o Docker Engine (Linux)
- IDE con soporte Spring (IntelliJ IDEA recomendado)
- Git

### Verificar instalación
```bash
java -version      # Java 17+
mvn -version       # Maven 3.9+
docker --version   # Docker 24+
docker compose version
```

### Puertos utilizados
| Puerto | Servicio |
|--------|----------|
| 5672 | RabbitMQ AMQP |
| 15672 | RabbitMQ Management UI |
| 8080 | Aplicación Spring Boot (Producer) |
| 8081 | Aplicación Consumer (Fase 3+) |

---

## Estructura del Proyecto

### Fase 1-2 (Monolito)
```
poc-rabbitmq/
├── docker-compose.yml
├── pom.xml
├── src/
│   ├── main/
│   │   ├── java/com/example/rabbitmq/
│   │   │   ├── RabbitMqPocApplication.java
│   │   │   ├── config/
│   │   │   │   └── RabbitConfig.java
│   │   │   ├── controller/
│   │   │   │   └── TareaController.java
│   │   │   ├── dto/
│   │   │   │   └── Tarea.java
│   │   │   ├── publisher/
│   │   │   │   └── TareaPublisher.java
│   │   │   └── consumer/
│   │   │       └── TareaConsumer.java
│   │   └── resources/
│   │       └── application.yml
│   └── test/
│       └── java/com/example/rabbitmq/
│           ├── integration/
│           │   └── TareaFlowIntegrationTest.java
│           └── unit/
│               └── TareaPublisherTest.java
└── README.md
```

### Fase 3+ (Microservicios)
```
poc-rabbitmq/
├── docker-compose.yml
├── pom.xml                          ← POM padre
├── common/                          ← Módulo compartido
│   ├── pom.xml
│   └── src/main/java/.../dto/
│       └── Tarea.java
├── producer/
│   ├── pom.xml
│   └── src/
└── consumer/
    ├── pom.xml
    └── src/
```

---

## Convenciones de Código

### Naming
```java
// Queues
public static final String TAREAS_QUEUE = "tareas.queue";
public static final String TAREAS_DLQ = "tareas.queue.dlq";

// Exchanges
public static final String TAREAS_EXCHANGE = "tareas.exchange";

// Routing Keys
public static final String TAREAS_ROUTING_KEY = "tareas.created";
```

### Configuración externalizada
```yaml
# application.yml
rabbitmq:
  queues:
    tareas: "tareas.queue"
    tareas-dlq: "tareas.queue.dlq"
  exchanges:
    tareas: "tareas.exchange"
  retry:
    max-attempts: 3
    initial-interval: 1000
    multiplier: 2.0
    max-interval: 10000
```

---

## Fase 1: Mínimo Viable

### Objetivo
Establecer el flujo completo de mensajería: Producer → RabbitMQ → Consumer.

### Arquitectura
```
[POST /api/v1/tareas] → [TareaPublisher] → RabbitMQ → [TareaConsumer] → Log
```

### Componentes

#### 1. docker-compose.yml
```yaml
version: '3.8'
services:
  rabbitmq:
    image: rabbitmq:3.12-management-alpine
    container_name: rabbitmq
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: guest
      RABBITMQ_DEFAULT_PASS: guest
    volumes:
      - rabbitmq_data:/var/lib/rabbitmq
    healthcheck:
      test: rabbitmq-diagnostics -q ping
      interval: 30s
      timeout: 10s
      retries: 5

volumes:
  rabbitmq_data:
```

#### 2. Modelo de dominio
```java
/**
 * DTO para representar una tarea en el sistema de mensajería.
 * Inmutable por diseño (record).
 */
public record Tarea(
    String id,
    String descripcion,
    Instant createdAt
) {
    /**
     * Factory method para crear una nueva tarea con ID y timestamp generados.
     */
    public static Tarea crear(String descripcion) {
        return new Tarea(
            UUID.randomUUID().toString(),
            descripcion,
            Instant.now()
        );
    }
}
```

#### 3. Configuración RabbitMQ
```java
@Configuration
public class RabbitConfig {

    public static final String TAREAS_QUEUE = "tareas.queue";

    @Bean
    public Queue tareasQueue() {
        return QueueBuilder.durable(TAREAS_QUEUE).build();
    }

    @Bean
    public Jackson2JsonMessageConverter messageConverter() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return new Jackson2JsonMessageConverter(mapper);
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         Jackson2JsonMessageConverter converter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(converter);
        return template;
    }
}
```

#### 4. Publisher
```java
@Service
@RequiredArgsConstructor
@Slf4j
public class TareaPublisher {

    private final RabbitTemplate rabbitTemplate;

    public void publish(Tarea tarea) {
        log.info("Publicando tarea: {}", tarea.id());
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea);
        log.debug("Tarea publicada exitosamente: {}", tarea);
    }
}
```

#### 5. Consumer
```java
@Component
@Slf4j
public class TareaConsumer {

    @RabbitListener(queues = RabbitConfig.TAREAS_QUEUE)
    public void consume(Tarea tarea) {
        log.info("Procesando tarea: {} - {}", tarea.id(), tarea.descripcion());
        // Aquí iría la lógica de negocio
        log.info("Tarea procesada exitosamente: {}", tarea.id());
    }
}
```

#### 6. Controller
```java
@RestController
@RequestMapping("/api/v1/tareas")
@RequiredArgsConstructor
@Slf4j
public class TareaController {

    private final TareaPublisher publisher;

    @PostMapping
    public ResponseEntity<TareaResponse> crearTarea(@Valid @RequestBody TareaRequest request) {
        Tarea tarea = Tarea.crear(request.descripcion());
        publisher.publish(tarea);

        return ResponseEntity
            .accepted()
            .body(new TareaResponse(tarea.id(), "Tarea encolada para procesamiento"));
    }

    public record TareaRequest(@NotBlank String descripcion) {}
    public record TareaResponse(String id, String mensaje) {}
}
```

#### 7. application.yml
```yaml
spring:
  application:
    name: rabbitmq-poc
  rabbitmq:
    host: localhost
    port: 5672
    username: guest
    password: guest

logging:
  level:
    com.example.rabbitmq: DEBUG
    org.springframework.amqp: INFO
```

### Tests

#### Test de integración
```java
@SpringBootTest
@Testcontainers
class TareaFlowIntegrationTest {

    @Container
    static RabbitMQContainer rabbitMQ = new RabbitMQContainer("rabbitmq:3.12-management-alpine");

    @DynamicPropertySource
    static void registerRabbitMQProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.rabbitmq.host", rabbitMQ::getHost);
        registry.add("spring.rabbitmq.port", rabbitMQ::getAmqpPort);
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void shouldEnqueueAndProcessTarea() {
        // Given
        var request = new TareaController.TareaRequest("Test tarea");

        // When
        var response = restTemplate.postForEntity("/api/v1/tareas", request, TareaController.TareaResponse.class);

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody().id()).isNotBlank();

        // Esperar procesamiento asíncrono
        await().atMost(5, TimeUnit.SECONDS)
               .untilAsserted(() -> /* verificar logs o estado */);
    }
}
```

### Criterios de éxito
- [ ] RabbitMQ levanta con `docker compose up -d`
- [ ] La aplicación arranca sin errores
- [ ] `POST /api/v1/tareas` devuelve `202 Accepted` con ID
- [ ] El consumer loguea el mensaje recibido
- [ ] La cola es visible en RabbitMQ Management UI (http://localhost:15672)
- [ ] Tests de integración pasan con Testcontainers

---

## Fase 2: Gestión de Errores y Resiliencia

### Objetivo
Implementar manejo robusto de errores con Dead Letter Queue y reintentos con backoff exponencial usando Spring Retry.

### Problema que resuelve
Sin manejo de errores:
- Mensaje falla → RabbitMQ reintenta infinitamente
- No hay visibilidad de fallos
- No hay forma de investigar mensajes problemáticos

### Arquitectura
```
[Cola Principal] → fallo → [Spring Retry 3x con backoff] → fallo final → [DLQ]
```

### Conceptos clave

**Dead Letter Queue (DLQ)**
Cola "cementerio" donde van los mensajes que no se pudieron procesar. No se pierden, se apartan para análisis manual o reprocesamiento.

**Spring Retry con Exponential Backoff**
```
Intento 1 → falla → espera 1s
Intento 2 → falla → espera 2s
Intento 3 → falla → espera 4s → DLQ
```

### Configuración

#### application.yml extendido
```yaml
spring:
  rabbitmq:
    listener:
      simple:
        acknowledge-mode: auto
        default-requeue-rejected: false

rabbitmq:
  retry:
    max-attempts: 3
    initial-interval: 1000
    multiplier: 2.0
    max-interval: 10000
```

#### RabbitConfig con DLQ
```java
@Configuration
@ConfigurationProperties(prefix = "rabbitmq")
@Getter @Setter
public class RabbitConfig {

    public static final String TAREAS_QUEUE = "tareas.queue";
    public static final String TAREAS_DLQ = "tareas.queue.dlq";
    public static final String TAREAS_DLX = "tareas.exchange.dlx";

    private RetryConfig retry = new RetryConfig();

    @Getter @Setter
    public static class RetryConfig {
        private int maxAttempts = 3;
        private long initialInterval = 1000;
        private double multiplier = 2.0;
        private long maxInterval = 10000;
    }

    @Bean
    public Queue tareasQueue() {
        return QueueBuilder.durable(TAREAS_QUEUE)
                .withArgument("x-dead-letter-exchange", TAREAS_DLX)
                .withArgument("x-dead-letter-routing-key", TAREAS_DLQ)
                .build();
    }

    @Bean
    public Queue dlqQueue() {
        return QueueBuilder.durable(TAREAS_DLQ).build();
    }

    @Bean
    public DirectExchange dlxExchange() {
        return new DirectExchange(TAREAS_DLX);
    }

    @Bean
    public Binding dlqBinding() {
        return BindingBuilder
                .bind(dlqQueue())
                .to(dlxExchange())
                .with(TAREAS_DLQ);
    }

    @Bean
    public RetryTemplate retryTemplate() {
        return RetryTemplate.builder()
                .maxAttempts(retry.getMaxAttempts())
                .exponentialBackoff(
                    retry.getInitialInterval(),
                    retry.getMultiplier(),
                    retry.getMaxInterval()
                )
                .retryOn(Exception.class)
                .build();
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            RetryTemplate retryTemplate,
            Jackson2JsonMessageConverter converter) {

        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(converter);
        factory.setAdviceChain(RetryInterceptorBuilder
                .stateless()
                .retryOperations(retryTemplate)
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build());
        return factory;
    }
}
```

#### Consumer con simulación de fallos
```java
@Component
@Slf4j
public class TareaConsumer {

    private final Random random = new Random();

    @Value("${app.simulate-failure-rate:0}")
    private int failureRate; // 0-100

    @RabbitListener(queues = RabbitConfig.TAREAS_QUEUE)
    public void consume(Tarea tarea) {
        log.info("Procesando tarea: {}", tarea.id());

        if (shouldSimulateFailure()) {
            log.warn("Simulando fallo para tarea: {}", tarea.id());
            throw new RuntimeException("Fallo simulado para testing");
        }

        // Lógica de negocio
        procesarTarea(tarea);
        log.info("Tarea procesada exitosamente: {}", tarea.id());
    }

    private boolean shouldSimulateFailure() {
        return failureRate > 0 && random.nextInt(100) < failureRate;
    }

    private void procesarTarea(Tarea tarea) {
        // Simulación de procesamiento
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

#### Consumer de DLQ (para monitorización)
```java
@Component
@Slf4j
public class DlqConsumer {

    @RabbitListener(queues = RabbitConfig.TAREAS_DLQ)
    public void handleFailedMessage(Message message) {
        log.error("Mensaje en DLQ: {}", new String(message.getBody()));
        log.error("Headers: {}", message.getMessageProperties().getHeaders());

        // Aquí se podría:
        // - Guardar en base de datos para análisis
        // - Enviar alerta
        // - Intentar reprocesar con lógica especial
    }
}
```

### Tests

```java
@SpringBootTest
@Testcontainers
class RetryAndDlqIntegrationTest {

    @Container
    static RabbitMQContainer rabbitMQ = new RabbitMQContainer("rabbitmq:3.12-management-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.rabbitmq.host", rabbitMQ::getHost);
        registry.add("spring.rabbitmq.port", rabbitMQ::getAmqpPort);
        registry.add("app.simulate-failure-rate", () -> "100"); // 100% fallo
    }

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Test
    void shouldSendToDlqAfterMaxRetries() {
        // Given
        Tarea tarea = Tarea.crear("Tarea que fallará");

        // When
        rabbitTemplate.convertAndSend(RabbitConfig.TAREAS_QUEUE, tarea);

        // Then - verificar que llega a DLQ
        await().atMost(30, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   Message dlqMessage = rabbitTemplate.receive(RabbitConfig.TAREAS_DLQ);
                   assertThat(dlqMessage).isNotNull();
               });
    }
}
```

### Criterios de éxito
- [ ] Mensajes que fallan van a la DLQ tras 3 reintentos
- [ ] Se observa backoff exponencial en los logs (1s, 2s, 4s)
- [ ] La DLQ es visible en RabbitMQ Management UI
- [ ] `app.simulate-failure-rate` permite probar fallos controlados
- [ ] Tests de integración verifican el flujo completo

---

## Fase 3: Separar Servicios (Microservicios)

### Objetivo
Dividir la aplicación en Producer y Consumer independientes, demostrando el verdadero desacoplamiento de la mensajería.

### Arquitectura
```
┌─────────────────┐         ┌─────────────────┐
│    Producer     │         │    Consumer     │
│   (puerto 8080) │         │   (puerto 8081) │
└────────┬────────┘         └────────┬────────┘
         │                           │
         │    POST /api/v1/tareas    │     @RabbitListener
         │                           │
         └──────────┐   ┌────────────┘
                    │   │
                    ▼   ▼
              ┌───────────────┐
              │   RabbitMQ    │
              │  tareas.queue │
              └───────────────┘
```

### Estructura del proyecto (Monorepo Maven)
```
poc-rabbitmq/
├── docker-compose.yml
├── pom.xml                          ← POM padre (packaging: pom)
├── common/
│   ├── pom.xml                      ← Módulo con DTOs compartidos
│   └── src/main/java/
│       └── com/example/rabbitmq/common/
│           ├── dto/
│           │   └── Tarea.java
│           └── constants/
│               └── RabbitConstants.java
├── producer/
│   ├── pom.xml                      ← Depende de common
│   └── src/
└── consumer/
    ├── pom.xml                      ← Depende de common
    └── src/
```

### POM Padre
```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
    </parent>

    <groupId>com.example</groupId>
    <artifactId>rabbitmq-poc</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <modules>
        <module>common</module>
        <module>producer</module>
        <module>consumer</module>
    </modules>

    <properties>
        <java.version>17</java.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>com.example</groupId>
                <artifactId>rabbitmq-poc-common</artifactId>
                <version>${project.version}</version>
            </dependency>
        </dependencies>
    </dependencyManagement>
</project>
```

### Módulo Common
```java
// RabbitConstants.java
public final class RabbitConstants {
    private RabbitConstants() {}

    public static final String TAREAS_QUEUE = "tareas.queue";
    public static final String TAREAS_DLQ = "tareas.queue.dlq";
    public static final String TAREAS_DLX = "tareas.exchange.dlx";
}
```

### Lo que demuestra esta fase

| Prueba | Qué demuestra |
|--------|---------------|
| Arrancar solo Producer, enviar mensajes | Mensajes esperan en cola |
| Arrancar Consumer después | Procesa mensajes pendientes |
| Tirar Consumer mientras Producer envía | Producer no se entera, sigue funcionando |
| Levantar Consumer de nuevo | No se perdió nada |
| Escalar Consumer a N instancias | Competing consumers pattern |

### docker-compose.yml actualizado
```yaml
version: '3.8'
services:
  rabbitmq:
    image: rabbitmq:3.12-management-alpine
    container_name: rabbitmq
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: guest
      RABBITMQ_DEFAULT_PASS: guest
    volumes:
      - rabbitmq_data:/var/lib/rabbitmq
    healthcheck:
      test: rabbitmq-diagnostics -q ping
      interval: 30s
      timeout: 10s
      retries: 5

  producer:
    build: ./producer
    ports:
      - "8080:8080"
    environment:
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      rabbitmq:
        condition: service_healthy

  consumer:
    build: ./consumer
    ports:
      - "8081:8081"
    environment:
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      rabbitmq:
        condition: service_healthy

volumes:
  rabbitmq_data:
```

### Criterios de éxito
- [ ] Producer arranca y funciona sin Consumer
- [ ] Consumer arranca y funciona sin Producer
- [ ] Mensajes sobreviven a reinicios del Consumer
- [ ] `mvn clean install` en raíz compila todos los módulos
- [ ] `docker compose up` levanta todo el stack
- [ ] Ambos servicios usan DTOs del módulo common

---

## Fase 4: Múltiples Consumers (Escalado Horizontal)

### Objetivo
Escalar horizontalmente los consumers para procesar más mensajes en paralelo usando el patrón "Competing Consumers".

### Arquitectura
```
                              ┌─► [Consumer 1] ─► Log
[Producer] ─► RabbitMQ ───────┼─► [Consumer 2] ─► Log
              (round-robin)   └─► [Consumer 3] ─► Log
```

### Concepto clave: Prefetch (QoS)

El `prefetch` controla cuántos mensajes puede tener un consumer "en vuelo" (sin ACK).

| Prefetch | Comportamiento | Caso de uso |
|----------|---------------|-------------|
| 1 | Reparto muy justo, bajo throughput | Tareas largas/pesadas |
| 10-50 | Balance entre justicia y throughput | Uso general |
| 100+ | Máximo throughput, reparto desigual | Tareas muy rápidas |

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        prefetch: 1  # Cada consumer recibe 1 mensaje a la vez
```

### Configuración para escalar
```yaml
# docker-compose.yml
services:
  consumer:
    build: ./consumer
    environment:
      SPRING_RABBITMQ_HOST: rabbitmq
    deploy:
      replicas: 3  # 3 instancias
```

O manualmente:
```bash
# Terminal 1
java -jar consumer.jar --server.port=8081

# Terminal 2
java -jar consumer.jar --server.port=8082

# Terminal 3
java -jar consumer.jar --server.port=8083
```

### Test de carga
```java
@Test
void shouldDistributeLoadAcrossConsumers() {
    // Enviar 100 mensajes rápidamente
    IntStream.range(0, 100)
             .forEach(i -> publisher.publish(Tarea.crear("Tarea " + i)));

    // Verificar distribución en logs
    // Consumer1: ~33, Consumer2: ~33, Consumer3: ~34
}
```

### Criterios de éxito
- [ ] Múltiples consumers procesan mensajes en paralelo
- [ ] Mensajes no se duplican (cada uno va a un solo consumer)
- [ ] Si un consumer muere, los otros continúan sin pérdida
- [ ] Prefetch=1 distribuye más equitativamente que prefetch=10
- [ ] `docker compose up --scale consumer=3` funciona

---

## Fase 5: Exchanges y Routing Avanzado

### Objetivo
Usar exchanges para routing inteligente de mensajes. El Producer no envía a colas directamente, sino al Exchange que decide el destino.

### Tipos de Exchange

#### 1. Direct Exchange
Entrega exacta por routing key.

```
Producer: routingKey="facturas"  ─► Exchange ─► Solo cola "facturas"
Producer: routingKey="pedidos"   ─► Exchange ─► Solo cola "pedidos"
```

#### 2. Fanout Exchange
Broadcast a todas las colas conectadas.

```
Producer ─► Exchange ─┬► Cola Notificaciones
                      ├► Cola Audit
                      └► Cola Analytics
```

#### 3. Topic Exchange
Routing por patrones con wildcards.

```
routingKey="solicitud.validada.españa"

Cola A escucha "solicitud.validada.*"   ─► ✓ Recibe
Cola B escucha "solicitud.#"            ─► ✓ Recibe
Cola C escucha "factura.*"              ─► ✗ No recibe
```

Wildcards:
- `*` = exactamente una palabra
- `#` = cero o más palabras

### Arquitectura de ejemplo
```
                              ┌─► notificaciones.queue ─► NotificacionesService
solicitud.exchange ───────────┼─► audit.queue          ─► AuditService
     (topic)                  └─► licencias.queue      ─► LicenciasService
         ▲
         │
    routingKey
         │
┌────────┴────────┐
│solicitud.validada│ ─► notificaciones (solicitud.*), audit (solicitud.#)
│solicitud.rechazada│ ─► notificaciones, audit, revision
│solicitud.aprobada│  ─► notificaciones, audit, licencias
└─────────────────┘
```

### Configuración
```java
@Configuration
public class ExchangeConfig {

    // Exchanges
    public static final String SOLICITUDES_EXCHANGE = "solicitudes.exchange";

    // Queues
    public static final String NOTIFICACIONES_QUEUE = "notificaciones.queue";
    public static final String AUDIT_QUEUE = "audit.queue";
    public static final String LICENCIAS_QUEUE = "licencias.queue";

    @Bean
    public TopicExchange solicitudesExchange() {
        return new TopicExchange(SOLICITUDES_EXCHANGE);
    }

    @Bean
    public Queue notificacionesQueue() {
        return QueueBuilder.durable(NOTIFICACIONES_QUEUE).build();
    }

    @Bean
    public Queue auditQueue() {
        return QueueBuilder.durable(AUDIT_QUEUE).build();
    }

    @Bean
    public Queue licenciasQueue() {
        return QueueBuilder.durable(LICENCIAS_QUEUE).build();
    }

    // Bindings
    @Bean
    public Binding notificacionesBinding() {
        return BindingBuilder
                .bind(notificacionesQueue())
                .to(solicitudesExchange())
                .with("solicitud.*");  // Recibe todas las solicitudes
    }

    @Bean
    public Binding auditBinding() {
        return BindingBuilder
                .bind(auditQueue())
                .to(solicitudesExchange())
                .with("solicitud.#");  // Recibe todo bajo solicitud.*
    }

    @Bean
    public Binding licenciasBinding() {
        return BindingBuilder
                .bind(licenciasQueue())
                .to(solicitudesExchange())
                .with("solicitud.aprobada");  // Solo aprobadas
    }
}
```

### Publisher con routing
```java
@Service
@RequiredArgsConstructor
public class SolicitudPublisher {

    private final RabbitTemplate rabbitTemplate;

    public void publicarCambioEstado(Solicitud solicitud, EstadoSolicitud nuevoEstado) {
        String routingKey = "solicitud." + nuevoEstado.name().toLowerCase();

        rabbitTemplate.convertAndSend(
            ExchangeConfig.SOLICITUDES_EXCHANGE,
            routingKey,
            solicitud
        );
    }
}
```

### Criterios de éxito
- [ ] Direct exchange enruta correctamente por routing key exacta
- [ ] Fanout exchange hace broadcast a todas las colas
- [ ] Topic exchange filtra con wildcards (`*` y `#`)
- [ ] Un mensaje puede llegar a múltiples colas según bindings
- [ ] Se visualizan exchanges y bindings en Management UI

---

## Estrategia de Testing

### Niveles de test

| Nivel | Herramienta | Qué testea |
|-------|-------------|------------|
| Unitario | JUnit 5, Mockito | Lógica de negocio aislada |
| Integración | Testcontainers | Flujo completo con RabbitMQ real |
| Contrato | No aplica en POC | Compatibilidad de mensajes |

### Dependencias de test
```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-test</artifactId>
        <scope>test</scope>
    </dependency>
    <dependency>
        <groupId>org.springframework.amqp</groupId>
        <artifactId>spring-rabbit-test</artifactId>
        <scope>test</scope>
    </dependency>
    <dependency>
        <groupId>org.testcontainers</groupId>
        <artifactId>rabbitmq</artifactId>
        <scope>test</scope>
    </dependency>
    <dependency>
        <groupId>org.awaitility</groupId>
        <artifactId>awaitility</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>
```

### Base class para tests de integración
```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
public abstract class AbstractIntegrationTest {

    @Container
    static RabbitMQContainer rabbitMQ = new RabbitMQContainer("rabbitmq:3.12-management-alpine")
            .withExposedPorts(5672, 15672);

    @DynamicPropertySource
    static void registerRabbitMQProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.rabbitmq.host", rabbitMQ::getHost);
        registry.add("spring.rabbitmq.port", rabbitMQ::getAmqpPort);
    }
}
```

---

## Referencias

- [Spring AMQP Reference](https://docs.spring.io/spring-amqp/reference/)
- [RabbitMQ Tutorials](https://www.rabbitmq.com/tutorials)
- [Spring Retry](https://github.com/spring-projects/spring-retry)
- [Testcontainers RabbitMQ](https://testcontainers.com/modules/rabbitmq/)
