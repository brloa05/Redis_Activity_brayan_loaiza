# Redis EDA Activity — ARSW 2026i
**Brayan Loaiza**

Implementación de una Arquitectura Orientada por Eventos (EDA) usando **Redis Streams** como broker de mensajes. Basado en los slides de la clase: *Arquitecturas orientadas por eventos — Ing. Rodrigo Gualtero*.

---

## Qué hace este proyecto

| Componente | Descripción |
|---|---|
| `TransferenciaProducer` | Publica eventos `TransferenciaCreada` al stream usando `XADD` |
| `FraudeConsumer` | Lee del grupo `fraude-group` con `XREADGROUP`, revisa el monto y hace `XACK` |
| `NotificacionConsumer` | Lee del grupo `notif-group`, envía alerta al usuario y hace `XACK` |
| `AuditoriaConsumer` | *(Actividad sugerida)* Lee del grupo `auditoria-group`, guarda registro completo y hace `XACK` |
| `SimulacionFallo` | *(Actividad sugerida)* Lee un evento **sin hacer XACK**, muestra el mensaje como pendiente con `XPENDING`, y luego otro consumidor lo reclama con `XCLAIM` |

---

## Estructura del proyecto

```
├── docker-compose.yml          # Redis 7 con persistencia
├── pom.xml                     # Maven + Jedis + Jackson
└── src/main/java/edu/eci/arsw/eda/
    ├── Main.java               # Orquesta el demo completo
    ├── RedisConfig.java        # Pool de conexiones y setup del stream
    ├── TransferenciaProducer.java
    ├── FraudeConsumer.java
    ├── NotificacionConsumer.java
    ├── AuditoriaConsumer.java  # Nuevo: actividad slide 10
    └── SimulacionFallo.java    # Nuevo: actividad slide 10
```

---

## Cómo ejecutar

### 1. Levantar Redis con Docker

```bash
docker-compose up -d
```

### 2. Verificar que Redis está corriendo

```bash
docker ps
# Debe aparecer redis-eda corriendo en el puerto 6379
```

### 3. Compilar y ejecutar

```bash
mvn compile exec:java -Dexec.mainClass="edu.eci.arsw.eda.Main"
```

O con el JAR:

```bash
mvn package
java -jar target/redis-eda-activity-1.0-SNAPSHOT.jar
```

---

## Flujo del demo (slide 3)

```
API recibe → Productor XADD → Stream banco.transferencias → Consumidor XREADGROUP → XACK
```

Los tres grupos ven su propia "copia lógica" del stream sin competir entre sí (slide 4).

---

## Actividad sugerida (slide 10)

### 1. `auditoria-group`
Tercer consumidor que registra cada `TransferenciaCreada` con todos sus campos. Actúa como consumidor pasivo de auditoría.

### 2. Simulación de caída antes del XACK
```
Consumidor lee evento (XREADGROUP)
    |
    ↓  ← FALLO (sin XACK)
Evento queda en PEL (Pending Entry List)
    |
XPENDING muestra el mensaje como pendiente
    |
Otro consumidor reclama con XCLAIM
    |
XACK confirma el procesamiento exitoso
```

---

## Comandos útiles de redis-cli para verificar

```bash
# Ver todos los eventos en el stream
docker exec -it redis-eda redis-cli XRANGE banco.transferencias - +

# Ver grupos creados
docker exec -it redis-eda redis-cli XINFO GROUPS banco.transferencias

# Ver mensajes pendientes en fraude-group
docker exec -it redis-eda redis-cli XPENDING banco.transferencias fraude-group - + 10

# Limpiar para volver a probar
docker exec -it redis-eda redis-cli DEL banco.transferencias
```

---

## Evidencia de funcionamiento

### Paso 1 — Inicialización del stream y grupos
<!-- Captura de pantalla: creación de fraude-group, notif-group, auditoria-group -->
![Paso 1 - Inicialización](docs/paso1-inicializacion.png)

### Paso 2 — Publicación de eventos (XADD)
<!-- Captura de pantalla: los 3 eventos TransferenciaCreada publicados con sus IDs -->
![Paso 2 - XADD](docs/paso2-xadd.png)

### Paso 3 — Simulación de caída antes del XACK
<!-- Captura de pantalla: CONSUMIDOR-CAIDO lee sin ACK → XPENDING muestra 1 pendiente → XCLAIM rescata → XPENDING = 0 -->
![Paso 3 - Simulación de fallo](docs/paso3-simulacion-fallo.png)

### Paso 4 — Consumidores procesando eventos
<!-- Captura de pantalla: fraude-group (alerta monto alto), notif-group, auditoria-group + log final -->
![Paso 4 - Consumidores](docs/paso4-consumidores.png)

---

## Conceptos clave aplicados (slide 2)

| Término | Implementación |
|---|---|
| **Evento** | `TransferenciaCreada` con `eventId` único |
| **Productor** | `TransferenciaProducer` — no sabe quién consume |
| **Consumidor** | `FraudeConsumer`, `NotificacionConsumer`, `AuditoriaConsumer` |
| **Broker** | Redis Streams (`banco.transferencias`) |
| **Stream/Topic** | `banco.transferencias` con grupos separados por responsabilidad |
| **Idempotencia** | `eventId` único en cada evento para evitar duplicados |
