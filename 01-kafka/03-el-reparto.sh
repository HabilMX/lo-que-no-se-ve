#!/usr/bin/env bash
# Experimento 3 — El reparto: grupo de consumidores, rebalanceo y el hueco que deja el que muere.
# Requiere el tópico lnsv-ordenes del experimento 1 (3 particiones).
# Qué se espera ver:
#   a) A entra solo al grupo lnsv-envios: se queda con las 3 particiones y lee los 9 eventos del experimento 1.
#   b) Entra B: rebalanceo. A suelta (revoked) y se reparten las 3 particiones entre A y B.
#      --members --verbose muestra quién tiene cuál.
#   c) B muere con kill -9. Se escriben 9 eventos nuevos; los que caen en las particiones de B NO los lee
#      nadie durante ~10 s (session.timeout.ms): el grupo muestra LAG en esas particiones y a B todavía como
#      miembro.
#   d) Vencido el plazo, A recibe las particiones de B y lee los eventos atrasados. Las horas de la izquierda
#      (hora en que A los leyó) contra la hora de la muerte de B miden el hueco.
# Guardas del fenómeno (no solo de cantidad): B tuvo al menos una partición; a las particiones de B les tocaron
# eventos nuevos; a los 4 s el LAG de esas particiones es igual a esos eventos y A no ha leído ninguno; al final
# A leyó exactamente esos eventos. En la corrida de salidas/03-el-reparto.txt fueron 6: a B le tocaron la 0 y la 1, y los 6 cayeron en la 1.
# Los consumidores corren con el protocolo de grupo «classic» (el valor por omisión de librdkafka) y su
# asignador por omisión (range,roundrobin), que es de los que sueltan todo y vuelven a repartir.
. "$(dirname "$0")/comun.sh"
asegurar_kafka_lnsv
exigir_sin_grupos lnsv-envios
registrar 03-el-reparto
G=lnsv-envios
FMT='%p · offset %o · %k · %s\n'
OPC=(-X auto.offset.reset=earliest -X session.timeout.ms=10000 -X heartbeat.interval.ms=1000 -u -f "$FMT")
# Antepone la hora en que el consumidor recibió cada línea
sellar() { while IFS= read -r l; do printf '%s %s %s\n' "$(hora)" "$1" "$l"; done; }
# fin_de <archivo de kafka-get-offsets> <partición>: offset de fin («lnsv-ordenes:P:FIN»)
fin_de() { awk -F: -v p="$2" '$1=="lnsv-ordenes" && $2==p {print $3}' "$1"; }
# lag_de <archivo de --describe> <partición>: columna LAG del renglón de esa partición
lag_de() { awk -v p="$2" '$2=="lnsv-ordenes" && $3==p {print $6}' "$1"; }
# leidos_por_A <partición> <desde offset>: cuántas líneas leyó A de esa partición con offset >= desde
leidos_por_A() { awk -v p="$1" -v d="$2" '$2=="A" && $3==p && $6+0>=d+0 {n++} END {print n+0}' "$SALIDAS/03-A.out"; }

# El tópico tiene que ser el del experimento 1 recién hecho: exactamente 9 eventos
ko --topic lnsv-ordenes > "$SALIDAS/03-inicio.txt" || fallar "no existe lnsv-ordenes: primero corre 01-el-cuaderno.sh"
TOTAL=$(awk -F: '{s+=$3} END {print s+0}' "$SALIDAS/03-inicio.txt")
[ "$TOTAL" -eq 9 ] || fallar "lnsv-ordenes tiene $TOTAL eventos y deben ser 9 (los del experimento 1). Para empezar de cero: $LIMPIAR"
: > "$SALIDAS/03-A.out"; : > "$SALIDAS/03-A.err"; : > "$SALIDAS/03-B.out"; : > "$SALIDAS/03-B.err"

titulo "a. Entra A"
cmd "kcat -b 127.0.0.1:19092 -X auto.offset.reset=earliest -X session.timeout.ms=10000 -X heartbeat.interval.ms=1000 -f '$FMT' -G $G lnsv-ordenes"
# En modo -G, kcat toma como tópico todo lo que va después del grupo: las opciones van ANTES de -G
$KCAT -b "$B" "${OPC[@]}" -G "$G" lnsv-ordenes \
  > >(sellar A >> "$SALIDAS/03-A.out") 2> >(sellar A >> "$SALIDAS/03-A.err") &
PA=$!
sleep 6
vivo "$PA" "el consumidor A"
echo "-- A leyó --"; cat "$SALIDAS/03-A.out"
exigir_exactas "$SALIDAS/03-A.out" 9 "lo que leyó A al entrar"
echo "-- bitácora de A --"; cat "$SALIDAS/03-A.err"

titulo "b. Entra B (mismo grupo)"
$KCAT -b "$B" "${OPC[@]}" -G "$G" lnsv-ordenes \
  > >(sellar B >> "$SALIDAS/03-B.out") 2> >(sellar B >> "$SALIDAS/03-B.err") &
PB=$!
sleep 8
echo "-- bitácora de A --"; cat "$SALIDAS/03-A.err"
echo "-- bitácora de B --"; cat "$SALIDAS/03-B.err"
cmd "kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group $G --members --verbose"
kg --describe --group "$G" --members --verbose
kg --describe --group "$G"
BPART=$(grep 'assigned:' "$SALIDAS/03-B.err" | tail -1 | grep -oE '\[[0-9]+\]' | tr -d '[]' | tr '\n' ' ')
[ -n "$BPART" ] || fallar "B no recibió ninguna partición: no hubo reparto que mostrar"
echo "B tiene: $BPART"

titulo "c. B muere sin avisar"
vivo "$PB" "el consumidor B"
ko --topic lnsv-ordenes > "$SALIDAS/03-antes.txt" || fallar "no pude leer el fin de las particiones"
kill -9 "$PB"; wait "$PB" 2>/dev/null
echo "[$(hora)] MURIÓ B"
$KCAT -P -b "$B" -t lnsv-ordenes -K: -X partitioner=murmur2_random <<'EOF'
ORD-2001:creada
ORD-2002:creada
ORD-2003:creada
ORD-2001:pagada
ORD-2002:pagada
ORD-2003:pagada
ORD-2001:enviada
ORD-2002:enviada
ORD-2003:enviada
EOF
[ $? -eq 0 ] || fallar "kcat no pudo escribir los 9 eventos nuevos"
echo "[$(hora)] escritos 9 eventos nuevos"
ko --topic lnsv-ordenes > "$SALIDAS/03-despues.txt" || fallar "no pude leer el fin de las particiones"
NUEVOS_B=0
for p in $BPART; do NUEVOS_B=$(( NUEVOS_B + $(fin_de "$SALIDAS/03-despues.txt" "$p") - $(fin_de "$SALIDAS/03-antes.txt" "$p") )); done
echo "eventos nuevos en las particiones de B: $NUEVOS_B"
[ "$NUEVOS_B" -gt 0 ] || fallar "a las particiones de B no les tocó ningún evento nuevo: esta corrida no muestra el hueco"
sleep 4
echo "-- a los 4 s: ¿qué ve el grupo? --"
kg --describe --group "$G" | tee "$SALIDAS/03-a-los-4s.txt"
echo "-- A ha leído hasta ahora --"; cat "$SALIDAS/03-A.out"
LAG_B=0; LEIDOS_B=0
for p in $BPART; do
  l=$(lag_de "$SALIDAS/03-a-los-4s.txt" "$p")
  case "$l" in ''|*[!0-9]*) fallar "no encontré el LAG de la partición $p (vale «${l}»)";; esac
  LAG_B=$(( LAG_B + l ))
  LEIDOS_B=$(( LEIDOS_B + $(leidos_por_A "$p" "$(fin_de "$SALIDAS/03-antes.txt" "$p")") ))
done
echo "a los 4 s: LAG en las particiones de B = $LAG_B · A ya leyó de ellas = $LEIDOS_B"
[ "$LAG_B" -eq "$NUEVOS_B" ] || fallar "a los 4 s el LAG de las particiones de B es $LAG_B y debía ser $NUEVOS_B"
[ "$LEIDOS_B" -eq 0 ] || fallar "A ya había leído $LEIDOS_B eventos de las particiones de B antes de que venciera el plazo"

titulo "d. Esperar a que venza el plazo de B"
sleep 12
echo "-- bitácora de A --"; cat "$SALIDAS/03-A.err"
echo "-- A leyó (la hora de la izquierda es cuándo) --"; cat "$SALIDAS/03-A.out"
vivo "$PA" "el consumidor A"
LEIDOS_B=0
for p in $BPART; do LEIDOS_B=$(( LEIDOS_B + $(leidos_por_A "$p" "$(fin_de "$SALIDAS/03-antes.txt" "$p")") )); done
echo "al final: A leyó de las particiones de B = $LEIDOS_B (se esperaban exactamente $NUEVOS_B)"
[ "$LEIDOS_B" -eq "$NUEVOS_B" ] || fallar "A leyó $LEIDOS_B de los $NUEVOS_B eventos atrasados de B"
kg --describe --group "$G" --members --verbose
kg --describe --group "$G"

titulo "e. A se va limpio (SIGTERM: cierra, confirma y se despide)"
kill -TERM "$PA"; wait "$PA" 2>/dev/null
sleep 2
cat "$SALIDAS/03-A.err" | tail -3
kg --describe --group "$G" --state
