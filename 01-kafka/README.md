# Lo que no se ve · Kafka — los experimentos

Los experimentos del artículo «Lo que no se ve · Kafka: ¿qué le pasa a una orden cuando el que la lee se muere?».
Levantan un Kafka de un solo nodo en tu máquina y lo ponen a prueba con `kcat`.

## Qué necesitas

- **Docker** con Docker Compose (`docker compose version`).
- **kcat** (`kcat -V`). En macOS: `brew install kcat`; en Debian o Ubuntu: `apt install kcat`. Si no está en
  tu `PATH`, córrelos con `KCAT=/ruta/a/kcat`.
- El **puerto 19092** libre. Kafka se publica solo en `127.0.0.1`: nadie de tu red lo ve.

## Qué hace cada script

| Script | Qué muestra |
|---|---|
| `00-levantar.sh` | Revisa que el 19092 esté libre, levanta Kafka (proyecto `lnsv`) y dice qué versión quedó |
| `01-el-cuaderno.sh` | El log: particiones, offsets, que la misma llave cae en la misma partición y en orden, y que leer no borra |
| `02-el-que-muere-sin-avisar.sh` | Un consumidor lee sin confirmar y muere; uno nuevo del mismo grupo recibe todo otra vez |
| `03-el-reparto.sh` | Dos consumidores se reparten las particiones; muere uno y sus particiones se atrasan hasta que vence su plazo |
| `98-control-positivo.sh` | Comprueba que las guardas sirven: le exige una línea a un tópico vacío y tiene que terminar en `FALLÓ` (código 2). Si termina en 0, no le creas a ningún verde |
| `99-bajar.sh` | Muestra qué va a bajar y solo lo baja con `CONFIRMAR_BAJA=si` |

`03` usa el tópico que crea `01`.

## Cómo se corren

```bash
./00-levantar.sh
./01-el-cuaderno.sh
./02-el-que-muere-sin-avisar.sh
./03-el-reparto.sh
./98-control-positivo.sh   # este SÍ tiene que fallar
CONFIRMAR_BAJA=si ./99-bajar.sh
```

Cada script guarda lo que imprime en `salidas/<script>.txt`. Ahí mismo están las salidas publicadas con el
artículo, medidas el 27-nov-2026 con Apache Kafka 4.3.1, kcat 1.7.0 y librdkafka 2.16.0. El compose usa
`apache/kafka:latest`: `00-levantar.sh` imprime tu versión, y si es otra, las salidas pueden variar en detalle.

Si un paso no mide lo que debe, el script se detiene con `FALLÓ: …` y código de salida 2. No solo cuenta líneas:
`01` exige exactamente 9 eventos; `02` exige que el consumidor muerto no haya confirmado nada; `03` exige que B
tenga una partición, que tras matarlo el `LAG` de esa partición sea igual a los eventos nuevos que le tocaron y
que A los lea después, no antes. Un experimento que no midió no termina en verde.

Cada corrida necesita un Kafka limpio. Si un script encuentra tópicos o grupos de una corrida anterior, se
detiene y te dice cómo empezar de cero (`CONFIRMAR_BAJA=si ./99-bajar.sh && ./00-levantar.sh`); no borra nada
por su cuenta.

Un detalle de kcat que aprendimos midiendo: `-X enable.auto.commit=false` **no** apaga la confirmación del
consumidor de grupo (`-G`). kcat prueba primero la configuración de tópico, donde esa llave es un alias viejo, y
la global se queda en `true`. Compruébalo con `kcat -X enable.auto.commit=false -X dump`. Por eso `02` usa
`-X enable.auto.offset.store=false`: el consumidor no guarda su posición y no hay nada que confirmar.

Los tiempos están cortos a propósito (plazo de sesión de 10 s en vez de los 45 s por omisión) para no esperar.

## Cómo se baja todo

`./99-bajar.sh` muestra qué contenedor se va a bajar y se detiene. Para bajarlo de verdad:
`CONFIRMAR_BAJA=si ./99-bajar.sh`, que hace `docker compose -p lnsv down`. No hay volúmenes: se van también los
tópicos, los grupos y los offsets. Solo toca lo del proyecto `lnsv`.
