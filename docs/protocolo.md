# Protocolo

## Tramas de los sockets

Monitor ↔ Central (dentro de TLS) y Monitor ↔ Engine usan el mismo formato:

```
<STX> DATA <ETX> <LRC>
0x02  UTF-8 0x03  XOR de todos los bytes de DATA
```

`DATA` es `TIPO#arg1#arg2...`. Solo el último argumento puede contener `#`. El
lector (`FrameReader`):

- acumula bytes hasta tener tramas completas;
- descarta lo que llegue antes de un `STX`;
- entrega `None` si el LRC no cuadra, y el receptor responde `NACK`;
- corta la conexión si un emisor envía más de 128 KB sin cerrar una trama.

### Monitor → Central

| Mensaje | Cuándo |
|---|---|
| `AUTH#<cp_id>#<token>` | Nada más conectar y tras renovar la clave |
| `PING` | Cada 2 s (latido) |
| `STATUS#<OK\|KO\|STOPPED\|RESERVED\|CHARGING>` | Cada cambio y con cada latido |

### Central → Monitor

| Mensaje | Efecto |
|---|---|
| `AUTH_OK` / `AUTH_KO#<motivo>` | Resultado de la autenticación |
| `START#<driver>#<sesión>#<precio>` | Reserva el punto para un conductor |
| `CANCEL#<sesión>#<motivo>` | Anula una reserva no enchufada |
| `STOP` / `RESUME` | Parada o reanudación (operador, clima o revocación) |
| `KEY_REVOKED` | El Monitor pide una clave nueva al Registry y se re-autentica |
| `CRYPTO_ERROR` / `CRYPTO_OK` | La Central no puede descifrar la telemetría / se ha recuperado |
| `ACK` / `NACK` | Confirmación de cada mensaje recibido |

### Monitor ↔ Engine

El Monitor reenvía al Engine `START`, `CANCEL`, `STOP`, `RESUME`,
`KEY_REVOKED`, `CRYPTO_ERROR` y `CRYPTO_OK`, y además le envía
`KEY#<clave>#<versión>`. El Engine envía `STATUS#...` cada segundo y
`NEED_KEY` cuando no tiene clave.

## Topics de Kafka

| Topic | Clave | Productor → consumidor | Contenido |
|---|---|---|---|
| `evc.driver.requests` | driver_id | Driver → Central | `{"type": "request_charge", "driver_id", "cp_id", "ts"}` |
| `evc.driver.<id>.events` | driver_id | Central → Driver | `type`: `authorized`, `denied`, `progress`, `incident`, `cancelled`, `ticket` |
| `evc.cp.telemetry` | cp_id | Engine → Central | `{"cp_id", "key_version", "ts", "data": <Fernet>}` |
| `evc.cp.status` | — | Central → Drivers | Estado público de la red cada 2 s |

Contenido cifrado de la telemetría:

```json
{"cp_id": "CP_01", "session_id": "…", "driver_id": "D001",
 "energy_kwh": 3.142, "ended": false, "ts": 1797542561.5}
```

Con `"ended": true` puede llevar `"reason"` (por ejemplo, `"Avería del punto
de recarga"`). En ese caso la sesión se cierra como `INTERRUPTED`; si no,
como `COMPLETED`.

Ticket:

```json
{"type": "ticket", "id": "…", "cp_id": "CP_01", "driver_id": "D001",
 "status": "COMPLETED", "price_per_kwh": 0.35, "energy_kwh": 12.476,
 "amount_eur": 4.37, "started_at": "…", "ended_at": "…", "end_reason": null}
```

Garantías:

- El productor es idempotente con `acks=all`.
- Los consumidores confirman el *offset* solo tras procesar cada mensaje, así
  que la entrega es *al menos una vez*.
- La Central tolera duplicados (D3 en [arquitectura](arquitectura.md)).
