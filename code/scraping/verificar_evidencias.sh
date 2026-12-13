#!/usr/bin/env bash
# verificar_evidencias.sh — regenera evidencias/salidas/10_scraping_verificacion.txt
# a partir del Parquet que dejó scraping_pnda.py en HDFS. No reinicia nada.
set -uo pipefail

EXAM_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$EXAM_DIR"
PY="${PYSPARK_PYTHON_CLUSTER:-/home/arbues/.local/share/uv/python/cpython-3.11-linux-x86_64-gnu/bin/python3.11}"
SALIDA="evidencias/salidas/10_scraping_verificacion.txt"
RAW="data/raw/examenes-laboratorio-enfermedad-renal-essalud"

{
echo "=============================================================="
echo " VERIFICACIÓN SCRAPING PNDA -> PARQUET HDFS — examen final CC531"
echo " host: $(hostname)   fecha: $(date --iso-8601=seconds)"
echo " usuario: $(whoami)  (sin root)"
echo "=============================================================="
echo
echo "--- 0. comando ejecutado del scraping -----------------------"
echo '$ PYSPARK_DRIVER_PYTHON='"$PY"' bash cluster/bin/cluster.sh nodo master spark-submit \'
echo '    --master spark://master:7077 --executor-memory 1g --total-executor-cores 4 \'
echo '    --conf spark.pyspark.python='"$PY"' \'
echo '    code/scraping/scraping_pnda.py'
echo '  (salida completa en evidencias/salidas/10_scraping.txt)'
echo
echo "--- 1. hdfs dfs -ls -R /parquet/pnda_erc | head -25 --------"
bash cluster/bin/cluster.sh nodo master hdfs dfs -ls -R /parquet/pnda_erc 2>&1 | head -25
echo "..."
echo "total de entradas (directorios de partición + ficheros):"
bash cluster/bin/cluster.sh nodo master hdfs dfs -ls -R /parquet/pnda_erc 2>&1 | wc -l
echo
echo "--- 2. tamaño y nº de objetos en HDFS -----------------------"
echo '$ hdfs dfs -du -s -h /parquet/pnda_erc'
bash cluster/bin/cluster.sh nodo master hdfs dfs -du -s -h /parquet/pnda_erc 2>&1
echo '$ hdfs dfs -count /parquet/pnda_erc   (dirs ficheros bytes)'
bash cluster/bin/cluster.sh nodo master hdfs dfs -count /parquet/pnda_erc 2>&1
echo
echo "--- 3. conteo/esquema/control leídos desde Parquet (Spark) --"
PYSPARK_DRIVER_PYTHON="$PY" bash cluster/bin/cluster.sh nodo master spark-submit \
   --master spark://master:7077 --executor-memory 1g --total-executor-cores 4 \
   --conf spark.pyspark.python="$PY" --conf spark.pyspark.driver.python="$PY" \
   "$EXAM_DIR/code/scraping/verificar_parquet.py" 2>&1 \
   | grep -vE ' (INFO|WARN) '
echo
echo "--- 4. cuadre con los CSV crudos (data/raw, descarga manual) -"
total=0
for f in "$RAW"/*.csv; do
  n=$(( $(wc -l < "$f") - 1 ))
  printf '%s\t%s filas de datos\n' "$(basename "$f")" "$n"
  total=$(( total + n ))
done
echo "suma de filas de los 2 CSV = $total"
echo
echo "--- 5. linaje generado por el job ---------------------------"
ls -l code/scraping/linaje_*.json | tail -3
python3 - <<'PY'
import glob, json
p = sorted(glob.glob('code/scraping/linaje_*.json'))[-1]
d = json.load(open(p))
print('fichero:', p)
print(json.dumps({k: d[k] for k in ('proceso', 'fecha_ejecucion', 'duracion_total_s',
                                    'tiempos_por_etapa_s', 'descubrimiento', 'cuadre')},
                 ensure_ascii=False, indent=1))
print('archivos descargados:')
for a in d['extraccion']['archivos']:
    print('  %-96s %8.2f MB %6d filas sha256=%s' % (a['archivo'], a['mb'], a['filas'], a['sha256']))
PY
echo
echo "--- 6. WAF del portal: por qué hace falta User-Agent de navegador ----"
echo '$ curl ... package_list   SIN User-Agent de navegador (curl/x.y)'
bash cluster/bin/cluster.sh nodo master bash -c 'curl -sS -o /dev/null -w "  -> HTTP %{http_code}\n" --user-agent "curl/8.5.0" https://www.datosabiertos.gob.pe/api/3/action/package_list' 2>&1
echo '$ curl ... package_list   CON User-Agent de Chrome'
bash cluster/bin/cluster.sh nodo master bash -c 'curl -sS -o /dev/null -w "  -> HTTP %{http_code}, %{size_download} bytes, %{time_total}s\n" --user-agent "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36" https://www.datosabiertos.gob.pe/api/3/action/package_list' 2>&1
echo '$ curl ... package_search?q=salud   (API documentada, con UA de navegador)'
bash cluster/bin/cluster.sh nodo master bash -c 'curl -sS -o /dev/null -D - --user-agent "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36" "https://www.datosabiertos.gob.pe/api/3/action/package_search?q=salud&rows=2" | head -4' 2>&1
echo '$ curl ... package_show?id=<slug>   (ruta usada por el job)'
bash cluster/bin/cluster.sh nodo master bash -c 'curl -sS -w "  -> HTTP %{http_code}, %{size_download} bytes\n" -o /dev/null --user-agent "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36" "https://www.datosabiertos.gob.pe/api/3/action/package_show?id=ex%C3%A1menes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patolog%C3%ADas-11"' 2>&1
} > "$SALIDA" 2>&1

echo "escrito: $SALIDA"
