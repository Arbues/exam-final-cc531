#!/usr/bin/env bash
# Ejecuta el ELT completo en el clúster.
#   ELT_SRC=<ruta HDFS del parquet> code/elt/run_elt.sh
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CL="$DIR/cluster/bin/cluster.sh"
SRC="${ELT_SRC:-hdfs://master:9000/parquet/pnda_erc}"
SQL="$DIR/code/elt/10_elt_erc.sql"
TMP="$DIR/code/elt/.generado"; mkdir -p "$TMP"

sed "s|@SRC@|$SRC|g" "$SQL" > "$TMP/elt.sql"
mkdir -p "$DIR/evidencias/salidas" "$DIR/resultados"
{
  echo "### ELT CC531 — fuente: $SRC — $(date -Iseconds)"
  echo
} > "$DIR/evidencias/salidas/20_elt.txt"

# el script corre dentro del nodo master (driver) contra el clúster
cp "$TMP/elt.sql" "$TMP/elt_remoto.sql"
bash "$CL" nodo master spark-sql --master spark://master:7077 \
     --conf spark.sql.shuffle.partitions=16 -f "$TMP/elt_remoto.sql" \
     2>&1 | grep -viE '^(2[0-9]/[0-9]{2}|WARN |INFO )' | tee -a "$DIR/evidencias/salidas/20_elt.txt"

# resumen JSON del ELT
bash "$CL" nodo master hdfs dfs -getmerge /resultados/elt "$DIR/resultados/elt_resumen.json"
echo "--- resultados/elt_resumen.json ---" >> "$DIR/evidencias/salidas/20_elt.txt"
cat "$DIR/resultados/elt_resumen.json" >> "$DIR/evidencias/salidas/20_elt.txt"
