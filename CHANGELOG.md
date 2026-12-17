# Cambios

## 1.1.0 (2026-12-17)

### Paneles
- Panel web del conductor (`evcharging driver --web-port`): red en vivo,
  petición de recarga con un clic, energía e importe mientras carga y tickets.
- Panel web de cada punto de recarga (`evcharging engine --web-port`): estado,
  sesión, clave y acciones de enchufar, desenchufar, avería y clave incorrecta.
- Estilos, cabeceras de seguridad y WebSocket comunes a los tres paneles.

### Demo
- CP_01 y el conductor D001 funcionan en manual desde sus paneles
  (http://localhost:8101 y http://localhost:9001). CP_02, CP_03 y D002 siguen
  en automático.
- La prueba de humo comprueba también los dos paneles nuevos.

## 1.0.0 (2026-12-17)

Primera versión como producto, reescrita desde cero a partir de la práctica de
Sistemas Distribuidos (Release 2).

### Arquitectura
- Paquete Python instalable con un único comando `evcharging` para todos los componentes.
- PostgreSQL con migraciones Alembic. Sustituye a la BD SQLite servida por un
  servicio que ejecutaba SQL recibido por HTTP.
- Kafka 4 en modo KRaft (sin Zookeeper) con productor idempotente y consumo
  *al menos una vez*.
- Lógica de la Central aislada de la E/S y probada de forma unitaria.
- La Central factura: el precio y el importe salen de la sesión que ella crea.

### Seguridad
- TLS en el socket Monitor ↔ Central (antes iba en claro, incluido el token).
- CA propia y verificación de certificados (antes `verify=False`).
- API keys para las acciones de operador y para el servicio de clima (antes la
  API estaba abierta).
- *Enrollment key* para dar de alta CPs (antes cualquiera podía hacerlo).
- Bloqueo temporal tras intentos fallidos de autenticación, por CP y por IP.
- Claves de CP cifradas en reposo con una *master key*.
- Rotación de tokens y renovación automática de claves tras una revocación.
- CSP y cabeceras de seguridad en el panel.

### Funcionalidad
- Sesiones de carga persistidas con historial y KPIs.
- Los CPs registrados aparecen como desconectados desde el arranque.
- Diario local del Engine: lo suministrado antes de una caída se factura al volver.
- Las reservas caducan si el vehículo no se enchufa.
- Peticiones de conductor con caducidad.
- Motivos de parada acumulables y persistentes.
- Nuevo centro de control web en tiempo real.
- Métricas Prometheus y logs JSON.
- Demo completa con Docker Compose y CI en GitHub Actions.
