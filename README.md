# EVCharging Network

[![CI](https://github.com/B1TT05/evcharging-network/actions/workflows/ci.yml/badge.svg)](https://github.com/B1TT05/evcharging-network/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12%20%7C%203.13-blue)
![Kafka](https://img.shields.io/badge/Kafka-4.1%20KRaft-black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-336791)
![Licencia](https://img.shields.io/badge/licencia-MIT-green)

Plataforma distribuida para operar una red de **puntos de recarga de vehículos
eléctricos**. Ofrece alta segura de cargadores, autorización de recargas en
tiempo real, telemetría cifrada de extremo a extremo y facturación por sesión.
Incluye además paradas automáticas por meteorología, auditoría de seguridad y
un centro de control web.

![Centro de control](docs/img/panel.png)

## Qué hace

- **Centro de control web**: estado en tiempo real (WebSocket) de cada punto
  de recarga, sesiones, conductores, eventos, KPIs de energía y facturación.
  En modo operador permite parar, reanudar y revocar claves.
- **Alta segura de cargadores** (Registry, HTTPS): cada punto recibe un token
  único. En base de datos solo se guarda su hash. Con ese token obtiene su
  clave de cifrado.
- **Recargas de principio a fin**: el conductor pide una recarga y la Central
  la autoriza o la deniega con motivo. El punto informa del consumo cada
  segundo y, al terminar, el conductor recibe su **ticket**. La sesión queda
  persistida con importe calculado en `Decimal`.
- **Telemetría cifrada** (Fernet, clave única por punto) a través de Kafka.
  Una clave errónea se detecta, se audita y se notifica al punto, y el sistema
  se recupera solo cuando vuelve la clave buena.
- **Revocación y rotación de claves** sin intervención humana: el Monitor pide
  una clave nueva al Registry y vuelve a autenticarse.
- **Clima**: un servicio consulta OpenWeather (o un fichero en la demo) y la
  Central deja fuera de servicio los puntos bajo 0 °C. Si el punto está
  cargando, espera a que termine.
- **Tolerancia a fallos**:
  - Latidos que detectan desconexiones.
  - Reconexión con espera exponencial.
  - Diario local en el cargador: si el Engine cae a mitad de una carga, al
    volver notifica lo suministrado y se factura.
  - Consumo Kafka *al menos una vez* con manejadores idempotentes.
  - Reservas que caducan si el vehículo no se enchufa.
- **Observabilidad**: `/health`, métricas Prometheus en `/metrics`, logs en
  JSON opcionales y auditoría consultable por API y en fichero JSON Lines.

## Arquitectura

```mermaid
flowchart LR
    subgraph CP["Punto de recarga (x N)"]
        E[Engine<br/>simulador del cargador] <-- "socket local<br/>STX·DATA·ETX·LRC" --> M[Monitor]
    end
    D[Driver<br/>app del conductor]
    W[Weather<br/>servicio de clima]
    R[Registry<br/>API REST · HTTPS]
    C[Central<br/>núcleo · API REST · panel]
    K[(Kafka<br/>KRaft)]
    P[(PostgreSQL)]
    OW[(OpenWeather)]
    B[Navegador]

    M -- "HTTPS · alta y clave" --> R
    M -- "TLS · AUTH, estado, órdenes" --> C
    E -- "telemetría cifrada" --> K
    D -- "peticiones" --> K
    K --> C
    C -- "respuestas, progreso, ticket" --> K --> D
    W -- "REST + API key" --> C
    W --> OW
    R --> P
    C --> P
    B -- "REST + WebSocket" --> C
```

| Componente | Responsabilidad | Comando |
|---|---|---|
| **Central** | Autoriza recargas, mantiene el estado de la red, factura, audita. Sirve la API REST y el panel. | `evcharging central` |
| **Registry** | Alta, baja y autenticación de puntos de recarga. Emite y renueva claves. | `evcharging registry` |
| **Engine** | Simula el hardware del cargador: enchufar, desenchufar, averías y consumo. | `evcharging engine` |
| **Monitor** | Puente entre el Engine y la Central. Se registra solo, distribuye la clave y vigila al Engine. | `evcharging monitor` |
| **Driver** | Aplicación del conductor: interactiva o con un fichero de servicios. | `evcharging driver` |
| **Weather** | Lecturas meteorológicas y alertas por helada. | `evcharging weather` |

Más detalle en [docs/arquitectura.md](docs/arquitectura.md).

## Demo en un minuto

Requisitos: Docker con Compose v2.

```bash
docker build -t evcharging:1.0.0 .
docker compose up -d
```

Abra **http://localhost:8080**. La demo levanta 13 contenedores:

- Kafka y PostgreSQL.
- Registry y Central.
- El servicio de clima.
- 3 puntos de recarga (Alicante 22 kW, Madrid 50 kW y Teruel 11 kW).
- 2 conductores que piden recargas sin parar.

Los secretos y la CA se generan la primera vez dentro de volúmenes de Docker.

Cosas que probar:

| Acción | Cómo |
|---|---|
| Ver la API interactiva | http://localhost:8080/api/docs |
| Entrar en modo operador | `docker compose exec central cat /etc/evcharging/secrets/operator_key` y péguela en **Modo operador** |
| Simular una helada en Teruel | Cambie `"Teruel": 4.0` por `-3.0` en [deploy/demo/weather.json](deploy/demo/weather.json) |
| Revocar la clave de un punto | Botón **Revocar clave** (modo operador) y vea en Auditoría cómo se emite la versión 2 |
| Tirar un cargador | `docker compose stop cp-02-engine` (pasa a Averiado) y `docker compose start cp-02-engine` |
| Ver tickets | `docker compose logs -f driver-d001` |
| Métricas | http://localhost:8080/metrics |

`docker compose down -v` lo borra todo.

## Desarrollo

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
make lint          # ruff + mypy --strict
make test-unit     # 94 pruebas, ~15 s, sin Docker
make test-integration   # Kafka y PostgreSQL reales con Testcontainers
```

Las pruebas unitarias incluyen un **sistema completo en proceso**: Registry
HTTPS, Central con sockets TLS, Engine y Monitor reales. Así los flujos de alta,
recarga, avería, revocación y clave errónea se prueban sin Docker. Las de
integración repiten los flujos de conductor con Kafka KRaft y PostgreSQL 18
reales. Esto incluye la caída del Engine a mitad de carga y su facturación
posterior.

## Seguridad

| Canal | Protección |
|---|---|
| Monitor → Registry | HTTPS con verificación contra la CA propia. Alta con *enrollment key* y operaciones con token Bearer. Bloqueo tras 5 fallos. |
| Monitor ↔ Central | TLS 1.2+ (mTLS opcional). Autenticación con token y bloqueo por CP e IP. |
| Engine → Central (Kafka) | Cifrado de extremo a extremo con una clave Fernet por punto. La Central descarta lo no cifrado y lo que se hace pasar por otro punto. |
| Operador y clima → Central | API keys en `X-API-Key`, comparación en tiempo constante, limitación de intentos y cabeceras de seguridad (CSP, `nosniff`, `DENY`). |
| En reposo | Tokens solo como hash SHA-256. Claves de los puntos cifradas con la *master key*. Ficheros de credenciales con permisos `0600`. |

El modelo de amenazas, los controles y los límites conocidos están en
[docs/seguridad.md](docs/seguridad.md).

## Documentación

- [Arquitectura y decisiones de diseño](docs/arquitectura.md)
- [Protocolo de sockets y mensajes Kafka](docs/protocolo.md)
- [Seguridad](docs/seguridad.md)
- [Despliegue en varias máquinas y operación](docs/despliegue.md)
- API: OpenAPI de la [Central](docs/openapi-central.json) y del
  [Registry](docs/openapi-registry.json) (también en `/api/docs` de cada servicio)

## Estructura

```
src/evcharging/
  central/      núcleo (core.py), servidor TLS de Monitores, API, panel web (static/)
  registry/     API REST de alta y autenticación
  cp/           Engine, Monitor y cliente del Registry
  driver/       cliente del conductor
  weather/      proveedores (OpenWeather, fichero) y servicio de clima
  security/     cifrado, PKI, TLS, auditoría, bloqueo por fuerza bruta
  db/           modelos SQLAlchemy, migraciones Alembic, acceso a datos
  common/       protocolo de tramas, bus Kafka, configuración, logs
tests/unit/        lógica, API, seguridad y sistema completo en proceso
tests/integration/ Kafka y PostgreSQL reales
deploy/demo/       ficheros de la demo de Docker Compose
```

## Origen

Nació como práctica de la asignatura de Sistemas Distribuidos (Universidad de
Alicante, 2025/26), que desarrollé de principio a fin. Esta versión es una
reescritura completa orientada a producto: nueva arquitectura, base de datos
relacional con migraciones, TLS en todos los canales, pruebas automatizadas, CI
y despliegue con contenedores.

## Licencia

[MIT](LICENSE)
