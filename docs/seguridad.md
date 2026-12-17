# Seguridad

## Activos y amenazas

| Activo | Amenaza | Control |
|---|---|---|
| Identidad de un punto de recarga | Suplantación para cobrar o sabotear | Token de 256 bits entregado una sola vez, guardado como hash SHA-256 y comparado en tiempo constante. Bloqueo temporal tras 5 fallos por CP y por IP. mTLS opcional. |
| Telemetría (energía consumida) | Lectura o manipulación en Kafka | Cifrado autenticado Fernet (AES-128-CBC + HMAC-SHA256) con clave única por CP. La Central exige que el `cp_id` cifrado coincida con el del sobre, así que un CP no puede firmar por otro. |
| Órdenes Central → CP | Inyección de `STOP`/`START` | Socket TLS 1.2+ verificado contra la CA propia. Solo se aceptan mensajes tras `AUTH_OK` y solo para el CP autenticado en esa conexión. |
| Claves de los CPs | Robo de la base de datos | Cifradas en reposo con la *master key* (`KeyVault`), que vive fuera de la BD (secreto montado como fichero). |
| API de operación | Paradas o revocaciones no autorizadas | API key de operador en `X-API-Key`, limitación de intentos (10 fallos/min → 5 min de bloqueo) y auditoría `API_UNAUTHORIZED`. Las consultas son públicas y de solo lectura. |
| Alta de CPs | Altas masivas falsas | *Enrollment key* separada de la de operador, que solo sirve para dar de alta. |
| Panel web | XSS, *clickjacking* | Contenido insertado siempre con `textContent`. Cabeceras `Content-Security-Policy` sin `unsafe-inline`, `X-Frame-Options: DENY`, `nosniff` y `no-referrer`. La API key del operador se guarda solo en `sessionStorage`. |
| Topics de Kafka | Inyección de nombres | Los identificadores se validan con `^[A-Za-z0-9_-]{1,32}$` antes de construir un topic o consultar la BD. |
| Credenciales en disco del CP | Lectura por otros usuarios | Fichero de token con permisos `0600`, escrito de forma atómica. Imagen Docker sin root (UID 10001). |
| Trazabilidad | Repudio, análisis forense | Auditoría de alta, baja, autenticación correcta o fallida, bloqueos, revocación y emisión de claves, errores de cifrado, cambios de estado, paradas, recargas y alertas de clima. Con fecha UTC, origen, IP y CP o conductor. Se guarda en BD (`GET /api/v1/audit`) y en JSON Lines. Nunca se registran secretos. |

## Ciclo de vida de las credenciales

```
alta (enrollment key) ──► token (hash en BD) ──► /session ──► clave Fernet v1
                                   │                                │
                    rotación: POST /token                 revocación desde la Central
                                   │                                │
                                   ▼                                ▼
                            token nuevo              clave = NULL, CP parado (key_revoked)
                                                                    │
                                             el Monitor llama a /session con su token
                                                                    │
                                                                    ▼
                                                 clave Fernet v2 ──► Engine ──► AUTH ──► CP operativo
```

## PKI

`evcharging pki init` crea una CA propia (ECDSA P-256) y certificados de
servidor con SAN (nombres DNS e IPs) o de cliente para mTLS. Los clientes
verifican siempre el certificado y el nombre del servidor. Se eliminó el
`verify=False` de la versión anterior. Las claves privadas se escriben con
permisos `0600`.

## Secretos

| Secreto | Quién lo usa | Generación |
|---|---|---|
| `master_key` | Central y Registry | `evcharging keys --out secrets/` |
| `operator_key` | Operadores (panel, API) | idem |
| `enrollment_key` | Instalador / Monitor (solo altas) | idem |
| `weather_key` | Servicio de clima | idem |
| Clave de OpenWeather | Servicio de clima | proveedor externo |

Todos admiten la variante `*_FILE` para Docker y Kubernetes secrets. Ninguno
está en el repositorio. `.gitignore` excluye `secrets/`, `certs/`, `.env` y el
estado de los CPs.

## Endurecimiento recomendado en producción

1. `EVC_HTTP_TLS=true`, o un proxy inverso con TLS, para la API y el panel.
   La demo los sirve por HTTP para no pedir confiar en la CA en el navegador.
2. `EVC_TLS_REQUIRE_CLIENT_CERT=true` con un certificado de cliente por CP
   (`evcharging pki init --client cp-01`): el token pasa a ser un segundo factor.
3. Kafka con `SASL_SSL` y ACLs: cada CP solo escribe en `evc.cp.telemetry`, y
   cada conductor solo escribe peticiones y lee su topic. La configuración ya
   lo admite (`EVC_KAFKA_SECURITY_PROTOCOL`, `EVC_KAFKA_SASL_*`).
4. Rotar los tokens de los CPs periódicamente (`evcharging cp rotate-token`) y
   la *master key* con una ventana de re-cifrado.
5. Enviar `audit.jsonl` a un SIEM.

## Límites conocidos

- Fernet no impide **reenviar** un mensaje de telemetría antiguo. El impacto es
  nulo porque la energía de una sesión nunca decrece y una sesión cerrada no
  se reabre, pero no hay un contador anti-replay explícito.
- El bloqueo por fuerza bruta vive en la memoria de cada proceso. Con varias
  réplicas de la Central habría que llevarlo a Redis o a la BD.
- El canal local Engine ↔ Monitor no va cifrado: escucha solo en `127.0.0.1` y
  se asume que ambos comparten máquina (o *pod*).
