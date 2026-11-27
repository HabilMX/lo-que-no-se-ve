#!/usr/bin/env bash
# Levanta el Kafka de los experimentos. Solo en una máquina donde nada más use el puerto 19092.
# Orden completo:  ./00-levantar.sh && ./01-el-cuaderno.sh && ./02-el-que-muere-sin-avisar.sh \
#                  && ./03-el-reparto.sh ; CONFIRMAR_BAJA=si ./99-bajar.sh   (99 borra el contenedor y sus datos)
. "$(dirname "$0")/comun.sh"
registrar 00-levantar

titulo "¿Está libre el puerto 19092?"
if lsof -nP -iTCP:19092 -sTCP:LISTEN >/dev/null 2>&1; then
  lsof -nP -iTCP:19092 -sTCP:LISTEN
  echo "ALTO: algo ya escucha en 19092. No se levanta nada." >&2
  exit 1
fi
echo "libre"

titulo "Levantar (proyecto lnsv)"
cmd "docker compose -p lnsv -f compose.yaml up -d --wait"
$DC up -d --wait || exit 1
$DC ps

titulo "Versiones"
cmd "docker compose -p lnsv exec kafka /opt/kafka/bin/kafka-topics.sh --version"
$DC exec -T kafka /opt/kafka/bin/kafka-topics.sh --version
cmd "kcat -V"
$KCAT -V | head -4
