#!/usr/bin/env bash
# Baja y BORRA el Kafka de los experimentos (contenedor y red del proyecto lnsv; no hay volúmenes, así que
# también se van los tópicos, los grupos y los offsets). Toca solo lo del proyecto lnsv.
# Primero muestra qué se va a bajar; solo baja si se corre con CONFIRMAR_BAJA=si:
#   CONFIRMAR_BAJA=si ./99-bajar.sh
. "$(dirname "$0")/comun.sh"
registrar 99-bajar
titulo "Lo que se va a bajar (proyecto lnsv)"
$DC ps -a
if [ "${CONFIRMAR_BAJA:-}" != "si" ]; then
  echo
  echo "No bajé nada. Si de verdad quieres borrar el contenedor y la red de arriba, corre:"
  echo "  CONFIRMAR_BAJA=si ./99-bajar.sh"
  exit 1
fi
titulo "Bajar"
$DC down
