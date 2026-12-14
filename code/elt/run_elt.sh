#!/usr/bin/env bash
# Ejecuta el ELT completo en el CLÚSTER (por defecto) o en el NODO ÚNICO.
#   code/elt/run_elt.sh                          -> clúster (master, 127.0.1.11)
#   ELT_ENTORNO=nodo1 code/elt/run_elt.sh        -> nodo único (nodo1, 127.0.2.11)
#   ELT_SRC=<ruta HDFS del parquet> code/elt/run_elt.sh   (fuerza la fuente)
#
# Parametrización del .sql:
#   @SRC@ -> ruta HDFS del Parquet del web scraping
#   @LOC@ -> URI del NameNode del entorno (LOCATION de la base lógica y del
#            directorio del resumen JSON)
# El metastore lo elige el hive-site.xml del entorno (SPARK_CONF_DIR del nodo):
# thrift://master:9083 para el clúster, thrift://nodo1:9084 para el nodo único.
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CL="$DIR/cluster/bin/cluster.sh"
ENTORNO="${ELT_ENTORNO:-cluster}"

case "$ENTORNO" in
  cluster) NODO=master; MASTER_URI="spark://master:7077"; LOC="hdfs://127.0.1.11:9000"
           SRC_DEF="hdfs://master:9000/parquet/pnda_erc"
           EVID="20_elt.txt";            RESUMEN="elt_resumen.json" ;;
  nodo1)   NODO=nodo1;  MASTER_URI="spark://nodo1:7077";  LOC="hdfs://127.0.2.11:9000"
           SRC_DEF="hdfs://nodo1:9000/parquet/pnda_erc"
           EVID="21_elt_nodo1.txt";      RESUMEN="elt_resumen_nodo1.json" ;;
  *) echo "entorno inválido: $ENTORNO (cluster|nodo1)" >&2; exit 1 ;;
esac

SRC="${ELT_SRC:-$SRC_DEF}"
SQL="$DIR/code/elt/10_elt_erc.sql"
TMP="$DIR/code/elt/.generado"; mkdir -p "$TMP"

sed -e "s|@SRC@|$SRC|g" -e "s|@LOC@|$LOC|g" "$SQL" > "$TMP/elt_$ENTORNO.sql"
mkdir -p "$DIR/evidencias/salidas" "$DIR/resultados"
{
  echo "### ELT CC531 — entorno: $ENTORNO — fuente: $SRC — $(date -Iseconds)"
  echo "### NameNode (LOCATION de la base): $LOC   master Spark: $MASTER_URI"
  echo "### script generado: code/elt/.generado/elt_$ENTORNO.sql"
  echo
} > "$DIR/evidencias/salidas/$EVID"

T0=$(date +%s.%N)
# el script corre dentro del nodo elegido (driver) contra su Spark master
bash "$CL" nodo "$NODO" spark-sql --master "$MASTER_URI" \
     --conf spark.sql.shuffle.partitions=16 -f "$TMP/elt_$ENTORNO.sql" \
     2>&1 | grep -viE '^(2[0-9]/[0-9]{2}|WARN |INFO |log4j)' | tee -a "$DIR/evidencias/salidas/$EVID"
T1=$(date +%s.%N)

# resumen JSON del ELT (se lee del HDFS del entorno, no de un archivo local)
bash "$CL" nodo "$NODO" hdfs dfs -getmerge /resultados/elt "$DIR/resultados/$RESUMEN"
{
  echo
  echo "### TIEMPO_PARED_SEG=$(python3 -c "print(f'{$T1-$T0:.2f}')")"
  echo "--- resultados/$RESUMEN ---"
  cat "$DIR/resultados/$RESUMEN"
} >> "$DIR/evidencias/salidas/$EVID"
echo "entorno=$ENTORNO  evidencia=evidencias/salidas/$EVID  resumen=resultados/$RESUMEN"
