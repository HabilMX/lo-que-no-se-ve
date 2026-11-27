#!/usr/bin/env bash
# Experimento 1 — El cuaderno: el log, las particiones, los offsets y el orden por llave.
# Qué se espera ver:
#   a) Los 9 eventos de 3 órdenes, cada uno con su partición y su offset.
#   b) Todos los eventos de una misma orden caen en la MISMA partición, y ahí en el orden en que se escribieron
#      (creada → pagada → enviada). Entre particiones no hay un orden global.
#   c) Leer no borra: la segunda lectura trae los mismos 9, con los mismos offsets.
#   d) El final de cada partición (log-end offset) suma 9.
# Nota: kcat usa por omisión el particionador «consistent_random» (CRC32). Se fija «murmur2_random» porque es
# el equivalente al del productor de Java, que es el que usan casi todas las aplicaciones.
. "$(dirname "$0")/comun.sh"
asegurar_kafka_lnsv
exigir_sin_topicos lnsv-ordenes
registrar 01-el-cuaderno

titulo "1. Crear el tópico con 3 particiones"
cmd "kafka-topics.sh --bootstrap-server localhost:19092 --create --topic lnsv-ordenes --partitions 3 --replication-factor 1"
kt --create --topic lnsv-ordenes --partitions 3 --replication-factor 1 || fallar "no se pudo crear lnsv-ordenes"
kt --describe --topic lnsv-ordenes

titulo "2. Escribir 9 eventos: 3 órdenes, 3 momentos cada una (llave = número de orden)"
cmd "kcat -P -b 127.0.0.1:19092 -t lnsv-ordenes -K: -X partitioner=murmur2_random <<EOF ... EOF"
$KCAT -P -b "$B" -t lnsv-ordenes -K: -X partitioner=murmur2_random <<'EOF'
ORD-1001:creada
ORD-1002:creada
ORD-1001:pagada
ORD-1003:creada
ORD-1002:pagada
ORD-1001:enviada
ORD-1003:pagada
ORD-1002:enviada
ORD-1003:enviada
EOF
rc=$?; echo "escritos (código de salida $rc)"; [ "$rc" -eq 0 ] || fallar "kcat no pudo escribir"

FMT='partición %p · offset %o · %k · %s\n'
titulo "3. Primera lectura, desde el principio"
cmd "kcat -C -b 127.0.0.1:19092 -t lnsv-ordenes -o beginning -e -q -f 'partición %p · offset %o · %k · %s\n'"
$KCAT -C -b "$B" -t lnsv-ordenes -o beginning -e -q -f "$FMT" > "$SALIDAS/01-lectura-1.txt"
cat "$SALIDAS/01-lectura-1.txt"
exigir_exactas "$SALIDAS/01-lectura-1.txt" 9 "la primera lectura"

titulo "4. Segunda lectura: ¿leer lo borró?"
$KCAT -C -b "$B" -t lnsv-ordenes -o beginning -e -q -f "$FMT" > "$SALIDAS/01-lectura-2.txt"
cat "$SALIDAS/01-lectura-2.txt"
exigir_exactas "$SALIDAS/01-lectura-2.txt" 9 "la segunda lectura"
echo "-- ¿idénticas una vez ordenadas? --"
if diff <(sort "$SALIDAS/01-lectura-1.txt") <(sort "$SALIDAS/01-lectura-2.txt") >/dev/null; then echo "sí, idénticas"; else fallar "las dos lecturas NO son idénticas"; fi

titulo "5. Agrupado por partición (el orden dentro de cada una)"
sort -s -k2,2n "$SALIDAS/01-lectura-1.txt"

titulo "6. ¿Dónde termina cada partición?"
cmd "kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic lnsv-ordenes"
ko --topic lnsv-ordenes
