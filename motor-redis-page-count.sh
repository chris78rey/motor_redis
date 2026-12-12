#!/bin/bash
set -euo pipefail

# Recalcula cada día las hojas del mes actual y de los meses anteriores recientes.
# Un periodo sigue recibiendo trámites durante semanas después de terminar el mes:
# si solo se cuenta el mes actual, cada mes queda congelado e incompleto en su último día.
#
# Variables opcionales:
#   PAGE_COUNT_MESES_ATRAS   meses anteriores a incluir (por defecto 3)
#   PAGE_COUNT_ESPERA_MAX    minutos máximos esperando a que el sistema esté libre (por defecto 90)

api="http://127.0.0.1:8091"
atras="${PAGE_COUNT_MESES_ATRAS:-3}"
espera_max="${PAGE_COUNT_ESPERA_MAX:-90}"

# Año y mes en zona horaria de Ecuador. Se parte del día 15 para restar meses sin saltos.
hasta=$(TZ=America/Guayaquil date +%Y%m)
desde=$(TZ=America/Guayaquil date -d "$(TZ=America/Guayaquil date +%Y-%m-15) -${atras} month" +%Y%m)

pedir() { /usr/bin/curl --fail --silent --show-error --max-time 60 "$@"; }
estado() { grep -o "\"$1\":\"[^\"]*\"" | head -1 | cut -d'"' -f4; }

for intento in $(seq 1 "$espera_max"); do
  # El conteo falla si alguna caché se está recargando: se espera a que las dos estén listas.
  info=$(pedir "${api}/api/cache/info")
  oracle=$(echo "$info" | estado full_cache_status)
  archivos=$(echo "$info" | estado filesystem_cache_status)
  if [ "$oracle" = "ready" ] && [ "$archivos" = "ready" ]; then
    echo "[$(date -Is)] Solicitando recalculo de hojas para los periodos ${desde} a ${hasta}"
    respuesta=$(pedir --request POST "${api}/api/reportes/hojas/recalcular?desde=${desde}&hasta=${hasta}")
    echo "$respuesta"
    if [ "$(echo "$respuesta" | estado status)" = "queued" ]; then
      exit 0
    fi
    motivo="conteo ocupado"
  else
    motivo="cachés no listas (oracle=${oracle:-?}, archivos=${archivos:-?})"
  fi
  echo "[$(date -Is)] Intento ${intento}/${espera_max}: ${motivo}; se reintenta en 60 s"
  sleep 60
done

echo "[$(date -Is)] ERROR: no se pudo encolar el conteo de hojas en ${espera_max} minutos" >&2
exit 1
