# Arquitectura

## Visión general

EVCharging Network separa **control** y **datos**:

- **Plano de control** (sincrónico, con estado de conexión). Cada Monitor
  mantiene un socket TLS con la Central, por el que viajan la autenticación,
  los latidos, el estado del cargador y las órdenes (`START`, `STOP`,
  `RESUME`, `CANCEL`, `KEY_REVOKED`...).
- **Plano de datos** (asíncrono, desacoplado). La telemetría de los cargadores
  y la comunicación con los conductores viajan por Kafka. Así la Central puede
  reiniciarse sin perder datos: los consumidores retoman desde su último
  *offset* confirmado.
- **Servicios REST**:
  - El **Registry** se encarga del ciclo de vida de los cargadores.
  - La **API de la Central** expone la consulta, la operación, el clima y las
    métricas, además del panel web.

```mermaid
sequenceDiagram
    autonumber
    participant M as Monitor
    participant R as Registry
    participant E as Engine
    participant C as Central
    participant K as Kafka
    participant D as Driver

    M->>R: POST /charging-points (enrollment key)
    R-->>M: token (una sola vez)
    M->>R: POST /charging-points/{id}/session (Bearer token)
    R-->>M: clave Fernet + versión
    M->>E: KEY#clave#versión
    M->>C: TLS · AUTH#CP_01#token
    C-->>M: AUTH_OK
    loop cada 2 s
        M->>C: PING · STATUS#OK
    end
    D->>K: evc.driver.requests {request_charge}
    K->>C: petición
    C->>M: START#D001#sesión#precio
    M->>E: START...
    C->>K: evc.driver.D001.events {authorized}
    Note over E: vehículo enchufado
    loop cada segundo
        E->>K: evc.cp.telemetry {cifrado}
        K->>C: descifra, actualiza la sesión
        C->>K: {progress} al conductor
    end
    E->>K: {cifrado, ended}
    K->>C: cierra la sesión (idempotente)
    C->>K: {ticket}
    K->>D: ticket
```

## Componentes

### Central (`evcharging.central`)

- **`core.py`**: toda la lógica de negocio en una clase sin E/S directa. Recibe
  eventos y produce efectos a través de puertos inyectados:
  - enlaces con Monitores;
  - bus de mensajes (`publish`);
  - almacenamiento;
  - auditoría;
  - eventos del panel.

  Gracias a eso tiene más de 30 pruebas unitarias deterministas, con reloj inyectado.
- **`monitor_server.py`**: servidor TCP con TLS y un hilo por Monitor. Exige
  `AUTH` en los 10 primeros segundos y no acepta nada antes. Un Monitor no
  puede hablar en nombre de otro CP.
- **`api.py`**: FastAPI con OpenAPI, WebSocket `/ws` para el panel,
  `/metrics` Prometheus y estáticos del panel.
- **`service.py`**: cableado. Aplica las migraciones, crea los topics y lanza
  los consumidores Kafka, el bucle periódico (latidos, reservas caducadas,
  sincronización con el Registry, publicación del estado) y uvicorn.

Estados de un punto de recarga:

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED
    DISCONNECTED --> AVAILABLE: AUTH_OK
    AVAILABLE --> RESERVED: recarga autorizada
    RESERVED --> CHARGING: primera telemetría
    RESERVED --> AVAILABLE: reserva caducada
    CHARGING --> AVAILABLE: fin (ticket)
    AVAILABLE --> STOPPED: operador / clima / revocación
    STOPPED --> AVAILABLE: sin motivos de parada
    AVAILABLE --> FAULTED: Engine KO o perdido
    CHARGING --> FAULTED: avería (incidencia al conductor)
    FAULTED --> AVAILABLE: Engine OK
    AVAILABLE --> DISCONNECTED: sin latido > 10 s
```

Las paradas se acumulan como **motivos** (`manual`, `weather`, `key_revoked`).
Así reanudar a mano no anula una alerta meteorológica activa. Los motivos se
guardan en BD y sobreviven a reinicios.

### Registry (`evcharging.registry`)

API REST sobre HTTPS. Comparte la base de datos con la Central: ese es el
contrato entre los dos, no hay llamadas directas entre ellos. La Central
detecta altas, bajas y cambios de ubicación con una sincronización cada 5 s.

### Punto de recarga (`evcharging.cp`)

- **Engine**: simulador del cargador. Puede funcionar en modo interactivo
  (teclas o panel web con `--web-port`) o automático (`--auto`, para demos). Cifra la telemetría y lleva un
  **diario** en disco con la sesión en curso: tras un reinicio, envía el cierre
  pendiente en cuanto recibe la clave. Solo borra el diario cuando Kafka
  confirma la entrega (`flush`).
- **Monitor**: se registra solo si no tiene token y obtiene la clave. Después
  mantiene las dos conexiones (Engine local y Central remota) con reconexión
  exponencial. Si pierde al Engine informa a la Central de avería.

### Paneles web

Los tres paneles (Central, conductor y CP) comparten `evcharging.common.web`:
cabeceras de seguridad y CSP, el WebSocket `/ws` sobre un `EventHub` y los
estilos comunes servidos en `/assets`. El estado se empuja por WebSocket y cada
acción devuelve también el estado nuevo, así que la interfaz no depende de que
llegue el siguiente mensaje.

### Driver y Weather

- **Driver**: publica peticiones y escucha su topic privado. En modo fichero
  ejecuta los servicios uno tras otro: espera el ticket de cada uno y deja
  4 s entre ellos. Ignora los eventos anteriores a cada petición y asocia el
  ticket a su sesión. Con `--web-port` sirve un panel propio: una sola
  petición activa a la vez y su fase (solicitada, autorizada, cargando) se
  conserva para quien abra el panel a mitad de una carga.
- **Weather**: consulta una vez por ciudad y ciclo. El proveedor es
  intercambiable (`openweather` o `static`) e informa a la Central del estado
  del proveedor.

## Datos

```mermaid
erDiagram
    charging_points ||--o{ charging_sessions : tiene
    charging_points {
        string id PK
        string location
        string registry_status "registered | active | revoked"
        string token_hash "SHA-256"
        text sealed_key "clave Fernet cifrada con la master key"
        int key_version
        numeric price_per_kwh "opcional, si no la tarifa global"
        json stop_reasons
        string last_status
    }
    charging_sessions {
        string id PK "UUID"
        string cp_id FK
        string driver_id
        string status "AUTHORIZED | CHARGING | COMPLETED | INTERRUPTED | CANCELLED"
        numeric price_per_kwh
        numeric energy_kwh
        numeric amount_eur
        timestamptz started_at
        timestamptz ended_at
        string end_reason
    }
    audit_events {
        int id PK
        timestamptz ts
        string source "central | registry"
        string event
        string ip
        string cp_id
        string driver_id
        json detail
    }
```

Las migraciones son de Alembic (`src/evcharging/db/migrations`) y cada servicio
las aplica al arrancar. Para desarrollo y pruebas se admite SQLite con el mismo
código.

## Decisiones de diseño

| # | Decisión | Motivo |
|---|---|---|
| D1 | **Kafka para datos, socket TLS para control** | La telemetría y los conductores no deben depender de que la Central esté viva. En cambio, las órdenes necesitan saber si el CP está conectado (latido). |
| D2 | **La Central factura, no el Engine** | El precio y el importe salen de la sesión que crea la Central. El Engine solo informa de energía: un cargador manipulado no puede fijar su precio. |
| D3 | **Cierre de sesión idempotente** | Kafka entrega *al menos una vez*. `close_session` solo actúa si la sesión está abierta, así que un mensaje repetido no genera dos tickets. La energía nunca decrece. |
| D4 | **Topic privado por conductor** (`evc.driver.<id>.events`) | Permite ACLs por conductor en Kafka. Ningún conductor lee tickets ajenos. |
| D5 | **Estado público sin datos personales** | `evc.cp.status` no incluye IPs ni identificadores de otros conductores. |
| D6 | **PostgreSQL compartido por Central y Registry** | Sustituye al antiguo servicio que ejecutaba SQL por HTTP, que era una superficie de ataque. Las transacciones son cortas y con `SELECT ... FOR UPDATE` en las filas críticas. |
| D7 | **Peticiones de conductor con caducidad (30 s)** | Si la Central estuvo caída, no procesa peticiones antiguas que el conductor ya dio por perdidas. |
| D8 | **Reservas con caducidad (90 s)** | Un conductor que no enchufa no bloquea el punto indefinidamente. |
| D9 | **Protocolo `<STX><DATA><ETX><LRC>` conservado** | Es el formato del cargador y está probado. Ahora se lee con un buffer (TCP puede juntar o partir tramas) y viaja dentro de TLS. |
| D10 | **Una única imagen Docker** | Todos los componentes comparten código. El comando elige el rol, igual que en `kubectl run`. |
