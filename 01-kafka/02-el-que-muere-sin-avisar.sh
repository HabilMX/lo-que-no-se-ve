#!/usr/bin/env bash
# Experimento 2 — El que se muere sin avisar: el offset confirmado (commit) es lo que dice «ya lo procesé».
# Qué se espera ver:
#   Paso 1: un consumidor del grupo lnsv-facturacion lee los 6 cobros SIN confirmar y se muere (kill -9).
#           Para que no confirme se usa enable.auto.offset.store=false, NO enable.auto.commit=false: medido el
#           27-nov, kcat manda «-X enable.auto.commit=false» a la configuración de TÓPICO, donde esa llave es un
#           alias viejo (auto.commit.enable) que el consumidor de grupo no lee; el enable.auto.commit global
#           sigue en true y confirma cada 5 s. Ver el código de kcat (try_conf_set) y CONFIGURATION.md de
#           librdkafka. Con offset.store en false, kcat -G nunca guarda una posición y no hay nada que confirmar.
#   Paso 2: justo después, el grupo todavía lo cuenta como miembro (el broker no sabe que murió) y no hay
#           offset confirmado (CURRENT-OFFSET y LAG sin valor).
#   Paso 3: pasado el session.timeout.ms (aquí 10 s), el grupo ya no tiene miembros activos ni offset
#           confirmado (si lo tiene, el script dice FALLÓ).
#   Paso 4: un consumidor NUEVO del mismo grupo vuelve a recibir los MISMOS 6 cobros: nada se perdió, pero
#           todo se entregó dos veces. Éste sí confirma al cerrar (enable.auto.commit queda en su valor, true).
#   Paso 5: el grupo queda con CURRENT-OFFSET 6, LOG-END-OFFSET 6, LAG 0.
#   Paso 6: llegan 2 cobros nuevos; el grupo muestra LAG 2 y el siguiente consumidor lee solo esos 2.
# Importante: en modo grupo (-G) NO se pasa «-o beginning»: kcat lo aplicaría a cada asignación y pisaría el
# offset confirmado. Para un grupo nuevo se usa auto.offset.reset=earliest.
. "$(dirname "$0")/comun.sh"
asegurar_kafka_lnsv
exigir_sin_topicos lnsv-cobros
exigir_sin_grupos lnsv-facturacion
registrar 02-el-que-muere-sin-avisar
G=lnsv-facturacion
FMT='leí offset %o · %k · %s\n'

titulo "0. Tópico de cobros (1 partición, para leerlo fácil) y 6 cobros"
kt --create --topic lnsv-cobros --partitions 1 --replication-factor 1 || fallar "no se pudo crear lnsv-cobros"
$KCAT -P -b "$B" -t lnsv-cobros -K: <<'EOF'
COB-01:ORD-1001 $500
COB-02:ORD-1002 $120
COB-03:ORD-1003 $980
COB-04:ORD-1004 $75
COB-05:ORD-1005 $310
COB-06:ORD-1006 $1500
EOF
[ $? -eq 0 ] || fallar "kcat no pudo escribir los cobros"

titulo "1. Un consumidor lee SIN confirmar… y se muere"
echo "-- dónde queda cada llave (kcat -X dump: «Global config» la lee el consumidor de grupo) --"
$KCAT -b "$B" -X enable.auto.offset.store=false -X dump 2>/dev/null \
  | grep -E '^# |^enable\.auto\.commit |^enable\.auto\.offset\.store |^auto\.commit\.enable '
cmd "kcat -b 127.0.0.1:19092 -X auto.offset.reset=earliest -X enable.auto.offset.store=false -X session.timeout.ms=10000 -f '$FMT' -G $G lnsv-cobros &"
# En modo -G, kcat toma como tópico todo lo que va después del grupo: las opciones van ANTES de -G
$KCAT -b "$B" -X auto.offset.reset=earliest -X enable.auto.offset.store=false \
  -X session.timeout.ms=10000 -u -f "$FMT" -G "$G" lnsv-cobros > "$SALIDAS/02-paso1.out" 2> "$SALIDAS/02-paso1.err" &
PID=$!
sleep 8
vivo "$PID" "el consumidor del paso 1"
cmd "kill -9 $PID   # sin cerrar: no se despide del grupo ni confirma nada"
kill -9 "$PID"; wait "$PID" 2>/dev/null
echo "[$(hora)] murió"
echo "-- lo que alcanzó a leer --"; cat "$SALIDAS/02-paso1.out"
exigir_exactas "$SALIDAS/02-paso1.out" 6 "lo que leyó el paso 1"
echo "-- su bitácora (stderr) --"; cat "$SALIDAS/02-paso1.err"
if grep -q CONFWARN "$SALIDAS/02-paso1.err"; then fallar "librdkafka avisó de una llave vieja: la configuración del paso 1 no es la que creemos"; fi

titulo "2. Justo después: ¿qué cree el grupo?"
cmd "kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group $G"
kg --describe --group "$G"
kg --describe --group "$G" --state

titulo "3. Esperar el session.timeout.ms (10 s) y volver a preguntar"
sleep 12
kg --describe --group "$G" | tee "$SALIDAS/02-paso3.txt"
kg --describe --group "$G" --state
CONF=$(awk '$2=="lnsv-cobros"{print $4}' "$SALIDAS/02-paso3.txt")
case "$CONF" in
  ''|-) echo "sin offset confirmado (CURRENT-OFFSET: ${CONF:-sin renglón})" ;;
  *) fallar "el consumidor muerto SÍ confirmó: CURRENT-OFFSET=$CONF" ;;
esac

titulo "4. Llega un consumidor NUEVO del mismo grupo"
cmd "kcat -b 127.0.0.1:19092 -X auto.offset.reset=earliest -c 6 -f '$FMT' -G $G lnsv-cobros"
con_tope 30 "$SALIDAS/02-paso4.out" "el consumidor del paso 4" \
  $KCAT -b "$B" -X auto.offset.reset=earliest -c 6 -f "$FMT" -G "$G" lnsv-cobros
cat "$SALIDAS/02-paso4.out"
exigir_exactas "$SALIDAS/02-paso4.out" 6 "lo que leyó el paso 4"

titulo "5. Ahora sí hay offset confirmado"
kg --describe --group "$G"

titulo "6. Llegan 2 cobros más"
printf 'COB-07:ORD-1007 $220\nCOB-08:ORD-1008 $640\n' | $KCAT -P -b "$B" -t lnsv-cobros -K: || fallar "kcat no pudo escribir COB-07 y COB-08"
kg --describe --group "$G"
cmd "kcat -b 127.0.0.1:19092 -X auto.offset.reset=earliest -c 2 -f '$FMT' -G $G lnsv-cobros"
con_tope 30 "$SALIDAS/02-paso6.out" "el consumidor del paso 6" \
  $KCAT -b "$B" -X auto.offset.reset=earliest -c 2 -f "$FMT" -G "$G" lnsv-cobros
cat "$SALIDAS/02-paso6.out"
exigir_exactas "$SALIDAS/02-paso6.out" 2 "lo que leyó el paso 6"
kg --describe --group "$G"
