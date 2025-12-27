# POC Microservicios - Sistema de Gestión de Solicitudes

## Visión General

POC de arquitectura de microservicios con stack Netflix (Eureka, Gateway, Feign) y RabbitMQ para eventos. Simula un sistema de gestión de solicitudes estilo administración pública/enterprise.

**Objetivo**: Demostrar comunicación síncrona (Feign) y asíncrona (RabbitMQ) entre microservicios con patrones enterprise reales.

**Nota importante**: Las acciones como envío de emails, generación de PDFs, llamadas a APIs externas se **simulan con logs**. No se implementa la lógica real, solo el flujo y la integración.

---

## Stack Tecnológico

| Tecnología | Versión | Propósito |
|------------|---------|-----------|
| Java | 17+ | LTS |
| Spring Boot | 3.2+ | Framework base |
| Spring Cloud | 2023.0.x | Netflix stack |
| Eureka Server | - | Service Discovery |
| Spring Cloud Gateway | - | API Gateway |
| OpenFeign | - | Cliente HTTP declarativo |
| Spring AMQP | - | Integración RabbitMQ |
| RabbitMQ | 3.12+ | Message broker |
| H2 | - | BD en memoria (auditoría) |
| Docker Compose | - | Orquestación local |
| Maven | 3.9+ | Multi-módulo |

---

## Arquitectura

```
                            ┌─────────────────┐
                            │  Eureka Server  │
                            │     :8761       │
                            └────────▲────────┘
                                     │ registra
         ┌───────────────────────────┼───────────────────────────┐
         │                           │                           │
         │      ┌────────────────────┼────────────────────┐      │
         │      │                    │                    │      │
┌────────┴───┐  │  ┌─────────────────┴─────────────────┐  │  ┌───┴────────┐
│ API Gateway│  │  │          Servicios               │  │  │ RabbitMQ   │
│   :8080    │  │  │                                   │  │  │ :5672      │
└─────┬──────┘  │  │  ┌─────────┐      ┌───────────┐  │  │  │ :15672     │
      │         │  │  │Solicitud│─Feign─│Validación│  │  │  └─────┬──────┘
      │ REST    │  │  │ :8081   │      │  :8082    │  │  │        │
      ▼         │  │  └────┬────┘      └───────────┘  │  │        │
   Usuarios     │  │       │                          │  │        │
                │  │       │ Publish                  │  │        │
                │  │       ▼                          │  │        │
                │  │  ┌─────────────────────────────────────┐     │
                │  │  │        solicitudes.exchange         │◄────┘
                │  │  └───┬─────────┬───────────┬───────────┘
                │  │      │         │           │
                │  │      ▼         ▼           ▼
                │  │  ┌───────┐ ┌───────┐ ┌───────────┐ ┌──────────────┐
                │  │  │Notif. │ │Docum. │ │ Auditoría │ │Integraciones │
                │  │  │:8083  │ │:8084  │ │   :8085   │ │    :8086     │
                │  │  └───────┘ └───────┘ └───────────┘ └──────────────┘
                │  │      │         │           │              │
                │  │      ▼         ▼           ▼              ▼
                │  │    📧📱       📄          💾           🌐🔔
                │  └──────────────────────────────────────────────────┘
                │
                └─────────────────────────────────────────────────────┘
```

---

## Servicios

### Resumen

| Servicio | Puerto | Base Path | Responsabilidad |
|----------|--------|-----------|-----------------|
| eureka-server | 8761 | - | Service Discovery |
| api-gateway | 8080 | /api/** | Punto de entrada, routing |
| solicitudes-service | 8081 | /api/solicitudes | CRUD, orquestación, publica eventos |
| validacion-service | 8082 | /api/validacion | Valida datos y reglas de negocio |
| notificaciones-service | 8083 | - | Consume eventos, simula email/SMS |
| documentos-service | 8084 | - | Consume eventos, simula generación PDF |
| auditoria-service | 8085 | /api/auditoria | Consume eventos, persiste en H2 |
| integraciones-service | 8086 | - | Consume eventos, simula APIs/webhooks |

---

## Estructura del Proyecto

```
poc-microservicios/
├── docker-compose.yml
├── pom.xml                              ← POM padre
├── common/                              ← DTOs y eventos compartidos
│   ├── pom.xml
│   └── src/main/java/com/example/common/
│       ├── dto/
│       │   ├── SolicitudDTO.java
│       │   └── ValidacionResultDTO.java
│       └── events/
│           ├── SolicitudEvent.java
│           └── EventType.java
├── eureka-server/
│   ├── pom.xml
│   └── src/
├── api-gateway/
│   ├── pom.xml
│   └── src/
├── solicitudes-service/
│   ├── pom.xml
│   └── src/
├── validacion-service/
│   ├── pom.xml
│   └── src/
├── notificaciones-service/
│   ├── pom.xml
│   └── src/
├── documentos-service/
│   ├── pom.xml
│   └── src/
├── auditoria-service/
│   ├── pom.xml
│   └── src/
└── integraciones-service/
    ├── pom.xml
    └── src/
```

---

## Módulo Common

### EventType.java
```java
public enum EventType {
    SOLICITUD_CREADA,
    SOLICITUD_VALIDADA,
    SOLICITUD_RECHAZADA,
    SOLICITUD_APROBADA,
    DOCUMENTO_GENERADO
}
```

### SolicitudDTO.java
```java
public record SolicitudDTO(
    String id,
    String solicitante,
    String email,
    String telefono,
    String tipo,           // LICENCIA, PERMISO, AUTORIZACION
    String descripcion,
    String estado,         // PENDIENTE, VALIDADA, RECHAZADA, APROBADA
    Instant createdAt
) {
    public static SolicitudDTO crear(String solicitante, String email, 
                                      String telefono, String tipo, 
                                      String descripcion) {
        return new SolicitudDTO(
            UUID.randomUUID().toString(),
            solicitante,
            email,
            telefono,
            tipo,
            descripcion,
            "PENDIENTE",
            Instant.now()
        );
    }
}
```

### SolicitudEvent.java
```java
public record SolicitudEvent(
    String eventId,
    EventType type,
    SolicitudDTO solicitud,
    String motivo,          // Para rechazos
    String documentoUrl,    // Para documento generado
    Instant timestamp
) {
    public static SolicitudEvent of(EventType type, SolicitudDTO solicitud) {
        return new SolicitudEvent(
            UUID.randomUUID().toString(),
            type,
            solicitud,
            null,
            null,
            Instant.now()
        );
    }
    
    public static SolicitudEvent rechazo(SolicitudDTO solicitud, String motivo) {
        return new SolicitudEvent(
            UUID.randomUUID().toString(),
            EventType.SOLICITUD_RECHAZADA,
            solicitud,
            motivo,
            null,
            Instant.now()
        );
    }
    
    public static SolicitudEvent documentoGenerado(SolicitudDTO solicitud, String url) {
        return new SolicitudEvent(
            UUID.randomUUID().toString(),
            EventType.DOCUMENTO_GENERADO,
            solicitud,
            null,
            url,
            Instant.now()
        );
    }
}
```

---

## Comunicación Síncrona: Feign

### ValidacionClient.java (en solicitudes-service)
```java
@FeignClient(name = "validacion-service")
public interface ValidacionClient {
    
    @PostMapping("/api/validacion/validar")
    ValidacionResultDTO validar(@RequestBody SolicitudDTO solicitud);
}
```

### ValidacionResultDTO.java
```java
public record ValidacionResultDTO(
    boolean valido,
    List<String> errores,
    String recomendacion    // APROBAR, RECHAZAR, REVISION_MANUAL
) {}
```

### Flujo síncrono
```
POST /api/solicitudes
    │
    ▼
SolicitudesController
    │
    ├──► Guarda solicitud (estado: PENDIENTE)
    │
    ├──► Feign call ──► ValidacionService.validar()
    │                         │
    │                         ▼
    │                   Valida reglas de negocio
    │                         │
    │    ◄── respuesta ◄──────┘
    │
    ├──► Actualiza estado según validación
    │
    └──► Publica evento a RabbitMQ
```

---

## Comunicación Asíncrona: RabbitMQ

### Exchange y Colas

```java
// Exchange principal (Topic)
public static final String SOLICITUDES_EXCHANGE = "solicitudes.exchange";

// Colas por servicio
public static final String NOTIFICACIONES_QUEUE = "notificaciones.queue";
public static final String DOCUMENTOS_QUEUE = "documentos.queue";
public static final String AUDITORIA_QUEUE = "auditoria.queue";
public static final String INTEGRACIONES_QUEUE = "integraciones.queue";

// Routing keys
// solicitud.creada
// solicitud.validada
// solicitud.rechazada
// solicitud.aprobada
// documento.generado
```

### Bindings (quién escucha qué)

| Cola | Binding Pattern | Eventos que recibe |
|------|-----------------|-------------------|
| notificaciones.queue | solicitud.* | Todos los estados |
| notificaciones.queue | documento.generado | Documento listo |
| documentos.queue | solicitud.aprobada | Solo aprobadas |
| auditoria.queue | # | TODO (wildcard) |
| integraciones.queue | solicitud.validada | Webhook a partner |
| integraciones.queue | solicitud.aprobada | API externa + webhook |

---

## Detalle por Servicio

### 1. eureka-server

Configuración estándar de Eureka Server.

```yaml
server:
  port: 8761

eureka:
  client:
    register-with-eureka: false
    fetch-registry: false
```

### 2. api-gateway

Routing a través de Eureka.

```yaml
server:
  port: 8080

spring:
  cloud:
    gateway:
      discovery:
        locator:
          enabled: true
          lower-case-service-id: true
      routes:
        - id: solicitudes
          uri: lb://solicitudes-service
          predicates:
            - Path=/api/solicitudes/**
        - id: auditoria
          uri: lb://auditoria-service
          predicates:
            - Path=/api/auditoria/**
```

### 3. solicitudes-service

**Responsabilidades:**
- CRUD de solicitudes
- Llama a validacion-service (Feign)
- Publica eventos a RabbitMQ

**Endpoints:**
```
POST   /api/solicitudes              → Crear nueva
GET    /api/solicitudes              → Listar todas
GET    /api/solicitudes/{id}         → Obtener una
PUT    /api/solicitudes/{id}/aprobar → Aprobar (manual)
PUT    /api/solicitudes/{id}/rechazar→ Rechazar (manual)
```

**Flujo de creación:**
```java
public SolicitudDTO crear(CrearSolicitudRequest request) {
    // 1. Crear DTO
    SolicitudDTO solicitud = SolicitudDTO.crear(...);
    
    // 2. Guardar (en memoria o H2)
    repository.save(solicitud);
    
    // 3. Publicar evento CREADA
    eventPublisher.publish(SolicitudEvent.of(SOLICITUD_CREADA, solicitud));
    
    // 4. Validar síncronamente
    ValidacionResultDTO resultado = validacionClient.validar(solicitud);
    
    // 5. Actualizar estado según validación
    if (resultado.valido()) {
        solicitud = solicitud.withEstado("VALIDADA");
        eventPublisher.publish(SolicitudEvent.of(SOLICITUD_VALIDADA, solicitud));
        
        // Auto-aprobar si la recomendación es APROBAR
        if ("APROBAR".equals(resultado.recomendacion())) {
            solicitud = solicitud.withEstado("APROBADA");
            eventPublisher.publish(SolicitudEvent.of(SOLICITUD_APROBADA, solicitud));
        }
    } else {
        solicitud = solicitud.withEstado("RECHAZADA");
        eventPublisher.publish(SolicitudEvent.rechazo(solicitud, 
            String.join(", ", resultado.errores())));
    }
    
    return repository.save(solicitud);
}
```

### 4. validacion-service

**Responsabilidades:**
- Validar datos de solicitud
- Aplicar reglas de negocio
- Retornar resultado síncrono

**Reglas de ejemplo:**
```java
public ValidacionResultDTO validar(SolicitudDTO solicitud) {
    List<String> errores = new ArrayList<>();
    
    // Regla 1: Email válido
    if (!isValidEmail(solicitud.email())) {
        errores.add("Email no válido");
    }
    
    // Regla 2: Teléfono español
    if (!solicitud.telefono().matches("^\\+34[6-9]\\d{8}$")) {
        errores.add("Teléfono debe ser español (+34...)");
    }
    
    // Regla 3: Descripción mínima
    if (solicitud.descripcion().length() < 20) {
        errores.add("Descripción muy corta (mínimo 20 caracteres)");
    }
    
    // Regla 4: Tipos permitidos
    if (!List.of("LICENCIA", "PERMISO", "AUTORIZACION").contains(solicitud.tipo())) {
        errores.add("Tipo no válido");
    }
    
    boolean valido = errores.isEmpty();
    String recomendacion = valido ? "APROBAR" : "RECHAZAR";
    
    // Simular que algunos van a revisión manual
    if (valido && solicitud.tipo().equals("LICENCIA")) {
        recomendacion = "REVISION_MANUAL";
    }
    
    log.info("✅ Validación completada: {} | Válido: {} | Recomendación: {}", 
             solicitud.id(), valido, recomendacion);
    
    return new ValidacionResultDTO(valido, errores, recomendacion);
}
```

### 5. notificaciones-service

**Responsabilidades:**
- Escuchar eventos
- Simular envío de email/SMS

**Consumer:**
```java
@RabbitListener(queues = "notificaciones.queue")
public void handleEvent(SolicitudEvent event) {
    SolicitudDTO sol = event.solicitud();
    
    switch (event.type()) {
        case SOLICITUD_CREADA -> {
            simulateEmail(sol.email(), 
                "Solicitud recibida", 
                "confirmacion-solicitud",
                Map.of("id", sol.id(), "tipo", sol.tipo()));
        }
        case SOLICITUD_VALIDADA -> {
            simulateEmail(sol.email(),
                "Solicitud en proceso",
                "solicitud-en-proceso",
                Map.of("id", sol.id()));
        }
        case SOLICITUD_RECHAZADA -> {
            simulateEmail(sol.email(),
                "Solicitud rechazada",
                "solicitud-rechazada",
                Map.of("id", sol.id(), "motivo", event.motivo()));
            simulateSms(sol.telefono(),
                "Su solicitud " + sol.id() + " ha sido rechazada");
        }
        case SOLICITUD_APROBADA -> {
            simulateEmail(sol.email(),
                "¡Solicitud aprobada!",
                "solicitud-aprobada",
                Map.of("id", sol.id()));
            simulateSms(sol.telefono(),
                "¡Enhorabuena! Su solicitud " + sol.id() + " ha sido aprobada");
        }
        case DOCUMENTO_GENERADO -> {
            simulateEmail(sol.email(),
                "Documento disponible",
                "documento-disponible",
                Map.of("id", sol.id(), "url", event.documentoUrl()));
        }
    }
}

private void simulateEmail(String to, String subject, String template, Map<String, String> vars) {
    log.info("📧 EMAIL ENVIADO");
    log.info("   To: {}", to);
    log.info("   Subject: {}", subject);
    log.info("   Template: {}", template);
    log.info("   Variables: {}", vars);
}

private void simulateSms(String phone, String message) {
    log.info("📱 SMS ENVIADO");
    log.info("   To: {}", phone);
    log.info("   Message: {}", message);
}
```

### 6. documentos-service

**Responsabilidades:**
- Escuchar eventos de aprobación
- Simular generación de PDF
- Publicar evento de documento generado

**Consumer:**
```java
@RabbitListener(queues = "documentos.queue")
public void handleAprobacion(SolicitudEvent event) {
    if (event.type() != EventType.SOLICITUD_APROBADA) return;
    
    SolicitudDTO sol = event.solicitud();
    
    // Simular tiempo de generación
    try {
        Thread.sleep(500 + random.nextInt(500));
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
    
    String filename = String.format("%s-%s-%s.pdf", 
        sol.tipo().toLowerCase(),
        sol.id().substring(0, 8),
        LocalDate.now());
    
    String url = "https://docs.example.com/solicitudes/" + filename;
    int sizeKb = 150 + random.nextInt(350);
    
    log.info("📄 PDF GENERADO");
    log.info("   Solicitud: {}", sol.id());
    log.info("   Archivo: {}", filename);
    log.info("   Tamaño: {} KB", sizeKb);
    log.info("   URL: {}", url);
    
    // Publicar evento de documento generado
    eventPublisher.publish(SolicitudEvent.documentoGenerado(sol, url));
}
```

### 7. auditoria-service

**Responsabilidades:**
- Escuchar TODOS los eventos
- Persistir en H2
- Exponer endpoint de consulta

**Entity:**
```java
@Entity
@Table(name = "audit_log")
public class AuditEntry {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    private String eventId;
    private String eventType;
    private String solicitudId;
    private String solicitante;
    private String estado;
    private String detalles;
    private Instant timestamp;
}
```

**Consumer:**
```java
@RabbitListener(queues = "auditoria.queue")
public void handleEvent(SolicitudEvent event) {
    AuditEntry entry = new AuditEntry();
    entry.setEventId(event.eventId());
    entry.setEventType(event.type().name());
    entry.setSolicitudId(event.solicitud().id());
    entry.setSolicitante(event.solicitud().solicitante());
    entry.setEstado(event.solicitud().estado());
    entry.setDetalles(buildDetalles(event));
    entry.setTimestamp(event.timestamp());
    
    repository.save(entry);
    
    log.info("💾 EVENTO AUDITADO");
    log.info("   EventId: {}", event.eventId());
    log.info("   Type: {}", event.type());
    log.info("   SolicitudId: {}", event.solicitud().id());
    log.info("   Timestamp: {}", event.timestamp());
}
```

**Endpoint:**
```
GET /api/auditoria                    → Listar todo
GET /api/auditoria/solicitud/{id}     → Por solicitud
GET /api/auditoria/tipo/{eventType}   → Por tipo de evento
```

### 8. integraciones-service

**Responsabilidades:**
- Simular llamadas a APIs externas
- Simular webhooks a partners

**Consumer:**
```java
@RabbitListener(queues = "integraciones.queue")
public void handleEvent(SolicitudEvent event) {
    SolicitudDTO sol = event.solicitud();
    
    switch (event.type()) {
        case SOLICITUD_VALIDADA -> {
            simulateWebhook(
                "https://partner.example.com/callbacks/solicitudes",
                Map.of(
                    "event", "SOLICITUD_VALIDADA",
                    "solicitudId", sol.id(),
                    "timestamp", event.timestamp().toString()
                )
            );
        }
        case SOLICITUD_APROBADA -> {
            // Llamada a API externa (ej: registro en sistema central)
            simulateApiCall(
                "Sistema Central de Licencias",
                "POST https://api.gobierno.es/licencias/registrar",
                Map.of(
                    "solicitante", sol.solicitante(),
                    "tipo", sol.tipo(),
                    "fechaAprobacion", Instant.now().toString()
                )
            );
            
            // Webhook a partner
            simulateWebhook(
                "https://partner.example.com/callbacks/solicitudes",
                Map.of(
                    "event", "SOLICITUD_APROBADA",
                    "solicitudId", sol.id(),
                    "tipo", sol.tipo()
                )
            );
        }
    }
}

private void simulateApiCall(String systemName, String endpoint, Map<String, String> payload) {
    int latency = 100 + random.nextInt(200);
    try {
        Thread.sleep(latency);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
    
    int status = random.nextInt(100) < 95 ? 200 : 503; // 95% éxito
    
    log.info("🌐 API EXTERNA LLAMADA");
    log.info("   Sistema: {}", systemName);
    log.info("   Endpoint: {}", endpoint);
    log.info("   Payload: {}", payload);
    log.info("   Status: {}", status);
    log.info("   Latencia: {} ms", latency);
}

private void simulateWebhook(String url, Map<String, String> payload) {
    int latency = 50 + random.nextInt(100);
    try {
        Thread.sleep(latency);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
    
    log.info("🔔 WEBHOOK ENVIADO");
    log.info("   URL: {}", url);
    log.info("   Payload: {}", payload);
    log.info("   Status: 200 OK");
    log.info("   Latencia: {} ms", latency);
}
```

---

## Docker Compose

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
    healthcheck:
      test: rabbitmq-diagnostics -q ping
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - microservices

  eureka-server:
    build: ./eureka-server
    container_name: eureka-server
    ports:
      - "8761:8761"
    healthcheck:
      test: curl -f http://localhost:8761/actuator/health || exit 1
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - microservices

  api-gateway:
    build: ./api-gateway
    container_name: api-gateway
    ports:
      - "8080:8080"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
    depends_on:
      eureka-server:
        condition: service_healthy
    networks:
      - microservices

  solicitudes-service:
    build: ./solicitudes-service
    container_name: solicitudes-service
    ports:
      - "8081:8081"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      eureka-server:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy
    networks:
      - microservices

  validacion-service:
    build: ./validacion-service
    container_name: validacion-service
    ports:
      - "8082:8082"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
    depends_on:
      eureka-server:
        condition: service_healthy
    networks:
      - microservices

  notificaciones-service:
    build: ./notificaciones-service
    container_name: notificaciones-service
    ports:
      - "8083:8083"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      eureka-server:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy
    networks:
      - microservices

  documentos-service:
    build: ./documentos-service
    container_name: documentos-service
    ports:
      - "8084:8084"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      eureka-server:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy
    networks:
      - microservices

  auditoria-service:
    build: ./auditoria-service
    container_name: auditoria-service
    ports:
      - "8085:8085"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      eureka-server:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy
    networks:
      - microservices

  integraciones-service:
    build: ./integraciones-service
    container_name: integraciones-service
    ports:
      - "8086:8086"
    environment:
      EUREKA_CLIENT_SERVICEURL_DEFAULTZONE: http://eureka-server:8761/eureka
      SPRING_RABBITMQ_HOST: rabbitmq
    depends_on:
      eureka-server:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy
    networks:
      - microservices

networks:
  microservices:
    driver: bridge
```

---

## Casos de Prueba

### 1. Flujo completo exitoso (Happy Path)

```bash
# Crear solicitud válida
curl -X POST http://localhost:8080/api/solicitudes \
  -H "Content-Type: application/json" \
  -d '{
    "solicitante": "Juan García",
    "email": "juan@example.com",
    "telefono": "+34666123456",
    "tipo": "PERMISO",
    "descripcion": "Solicitud de permiso para obras menores en vivienda unifamiliar"
  }'
```

**Resultado esperado en logs:**

```
[solicitudes-service]    Solicitud creada: abc-123
[validacion-service]     ✅ Validación completada: abc-123 | Válido: true | Recomendación: APROBAR
[notificaciones-service] 📧 EMAIL ENVIADO | To: juan@example.com | Subject: Solicitud recibida
[auditoria-service]      💾 EVENTO AUDITADO | Type: SOLICITUD_CREADA
[notificaciones-service] 📧 EMAIL ENVIADO | To: juan@example.com | Subject: Solicitud en proceso
[auditoria-service]      💾 EVENTO AUDITADO | Type: SOLICITUD_VALIDADA
[integraciones-service]  🔔 WEBHOOK ENVIADO | URL: https://partner.example.com/...
[notificaciones-service] 📧 EMAIL ENVIADO | To: juan@example.com | Subject: ¡Solicitud aprobada!
[notificaciones-service] 📱 SMS ENVIADO | To: +34666123456
[auditoria-service]      💾 EVENTO AUDITADO | Type: SOLICITUD_APROBADA
[integraciones-service]  🌐 API EXTERNA LLAMADA | Sistema: Sistema Central de Licencias
[integraciones-service]  🔔 WEBHOOK ENVIADO
[documentos-service]     📄 PDF GENERADO | Archivo: permiso-abc12345-2024-12-25.pdf
[notificaciones-service] 📧 EMAIL ENVIADO | Subject: Documento disponible
[auditoria-service]      💾 EVENTO AUDITADO | Type: DOCUMENTO_GENERADO
```

### 2. Flujo con rechazo (validación falla)

```bash
curl -X POST http://localhost:8080/api/solicitudes \
  -H "Content-Type: application/json" \
  -d '{
    "solicitante": "Ana López",
    "email": "email-invalido",
    "telefono": "123",
    "tipo": "OTRO",
    "descripcion": "Corto"
  }'
```

**Resultado esperado:**
```
[validacion-service]     ✅ Validación completada | Válido: false
[notificaciones-service] 📧 EMAIL ENVIADO | Subject: Solicitud rechazada
[notificaciones-service] 📱 SMS ENVIADO | Message: Su solicitud ha sido rechazada
[auditoria-service]      💾 EVENTO AUDITADO | Type: SOLICITUD_RECHAZADA
```

### 3. Consultar auditoría

```bash
# Todos los eventos
curl http://localhost:8080/api/auditoria

# Por solicitud
curl http://localhost:8080/api/auditoria/solicitud/abc-123

# Por tipo
curl http://localhost:8080/api/auditoria/tipo/SOLICITUD_APROBADA
```

### 4. Ver Eureka Dashboard

```
http://localhost:8761
```

### 5. Ver RabbitMQ Management

```
http://localhost:15672
Usuario: guest
Password: guest
```

---

## Notas de Implementación

### Para Claude Code

1. **Orden de implementación sugerido:**
   - common (DTOs y eventos primero)
   - eureka-server (infraestructura)
   - api-gateway
   - validacion-service (sin RabbitMQ, solo REST)
   - solicitudes-service (Feign + RabbitMQ publisher)
   - auditoria-service (consumer + H2)
   - notificaciones-service (consumer)
   - documentos-service (consumer + publisher)
   - integraciones-service (consumer)

2. **Cada servicio necesita:**
   - Dockerfile (multi-stage build)
   - application.yml con perfil docker
   - Registro en Eureka

3. **El módulo common debe ser dependencia de todos los servicios**

4. **Los consumers deben declarar sus colas y bindings**

5. **Usar @FeignClient con nombre del servicio registrado en Eureka**

---

## Referencias

- [Spring Cloud Netflix](https://spring.io/projects/spring-cloud-netflix)
- [Spring Cloud Gateway](https://spring.io/projects/spring-cloud-gateway)
- [Spring Cloud OpenFeign](https://spring.io/projects/spring-cloud-openfeign)
- [Spring AMQP](https://spring.io/projects/spring-amqp)
