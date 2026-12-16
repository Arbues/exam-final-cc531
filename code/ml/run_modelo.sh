#!/usr/bin/env bash
# Corre un script de ML en el clúster o en el nodo único, midiendo tiempo real,
# uso de CPU por núcleo y memoria (monitor_recursos.py), y guardando la salida.
#   code/ml/run_modelo.sh <archivo.scala> <cluster|nodo1>
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CL="$DIR/cluster/bin/cluster.sh"
SCRIPT="$1"; ENTORNO="${2:-cluster}"
NOMBRE="$(basename "$SCRIPT" .scala)"

case "$ENTORNO" in
  cluster) NODO=master; MASTER_URI="spark://master:7077" ;;
  nodo1)   NODO=nodo1;  MASTER_URI="spark://nodo1:7077"  ;;
  *) echo "entorno inválido: $ENTORNO (cluster|nodo1)" >&2; exit 1 ;;
esac

mkdir -p "$DIR/evidencias/salidas" "$DIR/resultados"
SALIDA="$DIR/evidencias/salidas/${NOMBRE}_${ENTORNO}.txt"
MONITOR="$DIR/resultados/monitor_${NOMBRE}_${ENTORNO}.csv"

# monitor de recursos del host en segundo plano
python3 "$DIR/code/monitor_recursos.py" "$MONITOR" 1 1800 &
MON_PID=$!
trap 'kill $MON_PID 2>/dev/null || true' EXIT

INICIO=$(date +%s.%N)
{
  echo "### $NOMBRE — entorno=$ENTORNO — master=$MASTER_URI — $(date -Iseconds)"
} > "$SALIDA"

set +e
bash "$CL" nodo "$NODO" env ENTORNO="$ENTORNO" spark-shell \
     --master "$MASTER_URI" \
     --executor-memory 1g --executor-cores 2 --total-executor-cores 8 \
     --driver-memory 2g --conf spark.ui.showConsoleProgress=false \
     -i "$DIR/code/ml/$SCRIPT" 2>&1 \
  | grep -viE '^([0-9]{2}/[0-9]{2}/[0-9]{2}|WARN |INFO |log4j)' >> "$SALIDA"
CODIGO=${PIPESTATUS[0]}
set -e

FIN=$(date +%s.%N)
TIEMPO=$(python3 -c "print(f'{$FIN-$INICIO:.2f}')")
kill $MON_PID 2>/dev/null || true

{
  echo
  echo "### código de salida: $CODIGO"
  echo "### TIEMPO_PARED_SEG=$TIEMPO"
} >> "$SALIDA"

echo "entorno=$ENTORNO script=$SCRIPT codigo=$CODIGO tiempo_pared_seg=$TIEMPO"
echo "salida:  $SALIDA"
echo "monitor: $MONITOR"
