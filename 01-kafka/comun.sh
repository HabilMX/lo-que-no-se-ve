# Lo comparten todos los experimentos. Se carga con: . "$(dirname "$0")/comun.sh"
set -u
AQUI="$(cd "$(dirname "$0")" && pwd)"
KCAT="${KCAT:-kcat}"
# 127.0.0.1 y no «localhost»: el puerto se publica solo en IPv4 (127.0.0.1:19092) y «localhost» puede
# resolverse primero a ::1 (IPv6). Medido el 27-nov: con «localhost», kcat probó ::1, lo rechazaron y terminó.
B=127.0.0.1:19092
DC="docker compose -p lnsv -f $AQUI/compose.yaml"
SALIDAS="$AQUI/salidas"
mkdir -p "$SALIDAS"

# Herramientas que vienen dentro de la imagen oficial (dentro del contenedor, localhost es el propio broker)
kt() { $DC exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 "$@"; }
kg() { $DC exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 "$@"; }
ko() { $DC exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:19092 "$@"; }

hora() { date +%H:%M:%S; }
titulo() { printf '\n========== %s  [%s] ==========\n' "$*" "$(hora)"; }
# Muestra el comando antes de correrlo, para copiarlo tal cual al artículo
cmd() { printf '$ %s\n' "$*"; }

# Un experimento que no midió NO puede terminar en verde: se detiene con código 2 y dice por qué.
fallar() { printf '\nFALLÓ: %s\n' "$*" >&2; exit 2; }
# exigir_lineas <archivo> <mínimo> <qué es>: cuenta con dos métodos y exige que coincidan y alcancen el mínimo
exigir_lineas() {
  local a b
  a=$(wc -l < "$1" | tr -d ' ')
  b=$(grep -c . "$1" || true)
  echo "conteo de $3: wc -l=$a · grep -c=$b (se esperaban al menos $2)"
  [ "$a" = "$b" ] || fallar "$3: los dos conteos no coinciden ($a contra $b)"
  [ "$a" -ge "$2" ] || fallar "$3: se esperaban al menos $2 líneas y hay $a"
}
# exigir_exactas <archivo> <n> <qué es>: como exigir_lineas, pero exige EXACTAMENTE n (ni una más)
exigir_exactas() {
  local a b
  a=$(wc -l < "$1" | tr -d ' ')
  b=$(grep -c . "$1" || true)
  echo "conteo de $3: wc -l=$a · grep -c=$b (se esperaban exactamente $2)"
  [ "$a" = "$b" ] || fallar "$3: los dos conteos no coinciden ($a contra $b)"
  [ "$a" -eq "$2" ] || fallar "$3: se esperaban exactamente $2 líneas y hay $a"
}

# Estado limpio: un tópico o grupo de una corrida anterior cambiaría offsets y conteos. No se borra nada en
# silencio: se detiene y dice cómo empezar de cero.
LIMPIAR="CONFIRMAR_BAJA=si ./99-bajar.sh && ./00-levantar.sh"
exigir_sin_topicos() {
  local lista t
  lista=$(kt --list) || fallar "no pude listar los tópicos"
  for t in "$@"; do
    if printf '%s\n' "$lista" | grep -qx "$t"; then fallar "ya existe el tópico $t de una corrida anterior. Para empezar de cero: $LIMPIAR"; fi
  done
}
exigir_sin_grupos() {
  local lista g
  lista=$(kg --list 2>/dev/null) || fallar "no pude listar los grupos"
  for g in "$@"; do
    if printf '%s\n' "$lista" | grep -qx "$g"; then fallar "ya existe el grupo $g de una corrida anterior. Para empezar de cero: $LIMPIAR"; fi
  done
}

# vivo <pid> <quién>: el consumidor tiene que seguir corriendo antes de matarlo
vivo() { kill -0 "$1" 2>/dev/null || fallar "$2 ya no estaba corriendo (revisa su .err en salidas/)"; }

# con_tope <segundos> <archivo> <quién> <comando…>: corre el comando con la salida al archivo; si no termina en
# el tope (por ejemplo, un consumidor que espera mensajes que nunca llegan), lo detiene y dice FALLÓ.
con_tope() {
  local tope=$1 salida=$2 quien=$3 pid t=0
  shift 3
  "$@" > "$salida" &
  pid=$!
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$t" -ge "$tope" ]; then
      kill -TERM "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
      cat "$salida"
      fallar "$quien no terminó en $tope s: se quedó esperando lo que no llegó"
    fi
    sleep 1; t=$((t+1))
  done
  wait "$pid" || { cat "$salida"; fallar "$quien terminó con error"; }
}

# Guarda: solo se corre contra NUESTRO Kafka (proyecto lnsv), nunca contra otro que escuche en 19092
asegurar_kafka_lnsv() {
  command -v "$KCAT" >/dev/null 2>&1 || fallar "no encuentro kcat (instálalo o define KCAT=/ruta/a/kcat)"
  [ -n "$($DC ps --status running -q kafka 2>/dev/null)" ] || fallar "el Kafka del proyecto lnsv no está corriendo. Primero 00-levantar.sh."
  "$KCAT" -L -b "$B" -m 5 >/dev/null 2>&1 || fallar "kcat no alcanza el broker en $B"
}

# Toda la salida del experimento queda también en salidas/<nombre>.txt
registrar() { exec > >(tee "$SALIDAS/$1.txt") 2>&1; }
