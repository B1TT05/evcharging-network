#!/usr/bin/env bash
# Prueba de humo de la demo de docker compose: espera a que los 3 CPs estén
# conectados, a que se cierre al menos una sesión de carga con ticket y a que
# respondan los paneles del CP manual (CP_01) y del conductor D001.
set -euo pipefail
URL=${1:-http://localhost:8080}
deadline=$((SECONDS + ${TIMEOUT:-240}))

overview() { curl -fsS "$URL/api/v1/overview"; }

echo "Esperando a la Central en $URL ..."
until overview >/dev/null 2>&1; do
  (( SECONDS < deadline )) || { echo "La Central no responde"; exit 1; }
  sleep 3
done

echo "Esperando a que los CPs se conecten y haya sesiones completadas ..."
while true; do
  read -r connected sessions < <(overview | python3 -c '
import json, sys
o = json.load(sys.stdin)
up = sum(cp["status"] != "DISCONNECTED" for cp in o["charging_points"])
print(up, o["kpis"]["sessions"])')
  echo "  CPs conectados: $connected/3 · sesiones cerradas: $sessions"
  if (( connected == 3 && sessions >= 1 )); then
    for panel in "${CP_PANEL:-http://localhost:8101}" "${DRIVER_PANEL:-http://localhost:9001}"; do
      curl -fsS "$panel/api/state" >/dev/null || { echo "Panel sin respuesta: $panel"; exit 1; }
      echo "  Panel operativo: $panel"
    done
    echo "Demo operativa"
    exit 0
  fi
  (( SECONDS < deadline )) || { echo "Tiempo agotado"; exit 1; }
  sleep 5
done
