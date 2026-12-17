# Despliegue y operación

## Una máquina

`docker compose up -d` (ver el [README](../README.md)). Es la referencia de
configuración: cada servicio de `docker-compose.yml` muestra las variables que
necesita.

## Varias máquinas

Ejemplo con tres equipos en una LAN:

| Equipo | IP | Rol |
|---|---|---|
| PC1 | 192.168.1.10 | Kafka, PostgreSQL, Central, Weather |
| PC2 | 192.168.1.11 | Conductores |
| PC3 | 192.168.1.12 | Registry, puntos de recarga (Engine + Monitor) |

### 1. Secretos y certificados (una vez, en un equipo de confianza)

```bash
pip install .          # desde el repositorio
evcharging keys --out secrets
evcharging pki init --out certs \
  --server central:192.168.1.10,central.local \
  --server registry:192.168.1.12,registry.local
```

Reparto de ficheros:

- **PC1**: `secrets/{master_key,operator_key,weather_key}`,
  `certs/{ca.pem,central.pem,central-key.pem}`.
- **PC3**: `secrets/{master_key,enrollment_key}`,
  `certs/{ca.pem,registry.pem,registry-key.pem}`.
- **Resto de equipos**: solo `certs/ca.pem`.

### 2. PC1: infraestructura y Central

```bash
KAFKA_HOST=192.168.1.10 docker compose up -d kafka postgres
export EVC_DATABASE_URL=postgresql://evc:evc-demo@localhost:5432/evcharging
export EVC_MASTER_KEY_FILE=secrets/master_key EVC_OPERATOR_KEYS_FILE=secrets/operator_key
export EVC_WEATHER_KEY_FILE=secrets/weather_key EVC_TLS_CA=certs/ca.pem
export EVC_TLS_CERT=certs/central.pem EVC_TLS_KEY=certs/central-key.pem
evcharging central --kafka 192.168.1.10:9092
```

En otra terminal, el clima:

```bash
EVC_WEATHER_KEY_FILE=secrets/weather_key EVC_TLS_CA=certs/ca.pem \
EVC_PROVIDER=openweather EVC_OPENWEATHER_API_KEY_FILE=secrets/openweather_api_key \
evcharging weather --central-url https://192.168.1.10:8080
```

`KAFKA_HOST` es la dirección que Kafka anuncia a los clientes. Si se deja en
`localhost`, los demás equipos conectan al arranque pero después intentan
hablar con su propia máquina.

### 3. PC3: Registry y puntos de recarga

```bash
export EVC_DATABASE_URL=postgresql://evc:evc-demo@192.168.1.10:5432/evcharging
export EVC_MASTER_KEY_FILE=secrets/master_key EVC_ENROLLMENT_KEY_FILE=secrets/enrollment_key
EVC_TLS_CERT=certs/registry.pem EVC_TLS_KEY=certs/registry-key.pem evcharging registry

# Un CP = un Engine + un Monitor (cada uno en su terminal)
evcharging engine --cp-id CP_01 --listen-port 6001 --kafka 192.168.1.10:9092
EVC_TLS_CA=certs/ca.pem EVC_ENROLLMENT_KEY_FILE=secrets/enrollment_key \
evcharging monitor --cp-id CP_01 --location Alicante --engine-port 6001 \
  --central-host 192.168.1.10 --registry-url https://192.168.1.12:8443
```

El Monitor da de alta el CP la primera vez y guarda su token en
`state/CP_01.token`. A partir de ahí ya no necesita la enrollment key.

Teclas del Engine interactivo: **E** enchufar, **D** desenchufar, **C** avería,
**O** reparar, **X** clave incorrecta, **R** restaurar clave, **S** estado,
**Q** salir.

Con `--web-port 8101` el Engine sirve además su **panel web** con las mismas
acciones. Escucha en `127.0.0.1` salvo que se indique `--web-host 0.0.0.0`:
es una consola de mantenimiento y no lleva autenticación, así que solo debe
exponerse en una red de confianza. Sin terminal (por ejemplo en un contenedor)
el panel sustituye al teclado.

### 4. PC2: conductores

```bash
evcharging driver --driver-id D001 --kafka 192.168.1.10:9092 --web-port 9001  # panel web
evcharging driver --driver-id D002 --kafka 192.168.1.10:9092                  # consola
evcharging driver --driver-id D003 --kafka 192.168.1.10:9092 --services servicios.txt
```

El panel del conductor (`http://localhost:9001`) muestra la red en vivo, pide
recargas, sigue la carga y guarda los tickets de la sesión. Como el del CP,
escucha en `127.0.0.1` por defecto.

### Puertos

| Equipo | Puerto | Servicio |
|---|---|---|
| PC1 | 9092 | Kafka |
| PC1 | 5432 | PostgreSQL (solo hacia PC3) |
| PC1 | 7070 | Central: Monitores (TLS) |
| PC1 | 8080 | Central: API y panel |
| PC3 | 8443 | Registry (HTTPS) |
| PC3 | 8101… | Panel de cada CP (opcional, red local) |
| PC2 | 9001… | Panel de cada conductor (opcional, red local) |

## Operación

| Tarea | Cómo |
|---|---|
| Salud | `GET /health` en Central y Registry (`status: ok/degraded` y detalle de BD, Kafka y servidor de Monitores) |
| Métricas | `GET /metrics` (Prometheus): CPs por estado, sesiones y energía de las últimas 24 h |
| Auditoría | `GET /api/v1/audit?event=AUTH_FAILED&cp_id=CP_01` (API key de operador), o `audit.jsonl` |
| Parar o reanudar un CP | Panel en modo operador, o `POST /api/v1/charging-points/{id}/stop`/`resume` |
| Revocar la clave de un CP | Panel, o `POST /api/v1/charging-points/{id}/revoke-key`. El CP obtiene una clave nueva por sí solo. |
| Cambiar la ubicación de un CP | `evcharging cp location "Elche"` en el equipo del CP |
| Rotar el token de un CP | `evcharging cp rotate-token` |
| Dar de baja un CP | `evcharging cp unregister` (o `DELETE /api/v1/admin/charging-points/{id}` con la clave de operador) |
| Logs en JSON | `EVC_LOG_JSON=true` |
| Migraciones | Automáticas al arrancar, o `evcharging migrate` |

## Configuración

Todas las opciones están en [`.env.example`](../.env.example). Prioridad:
argumentos de línea de comandos, después variables de entorno y después el
fichero `.env`.
