#!/usr/bin/env bash
# Control positivo: demuestra que las guardas SÍ detienen un experimento que no midió nada.
# Lee un tópico vacío a propósito y le exige 1 línea. Tiene que decir FALLÓ y terminar con código 2.
# Si este script termina en 0, las guardas no sirven y ningún verde de 01 a 03 vale.
. "$(dirname "$0")/comun.sh"
asegurar_kafka_lnsv
registrar 98-control-positivo

titulo "Tópico vacío a propósito"
kt --create --if-not-exists --topic lnsv-control-vacio --partitions 1 --replication-factor 1
$KCAT -C -b "$B" -t lnsv-control-vacio -o beginning -e -q > "$SALIDAS/98-vacio.txt"
echo "-- se le exige 1 línea a una lectura vacía: tiene que decir FALLÓ --"
exigir_lineas "$SALIDAS/98-vacio.txt" 1 "la lectura del tópico vacío"
echo "ESTO NO DEBERÍA VERSE: la guarda dejó pasar una lectura vacía"
