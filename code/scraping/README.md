# `code/scraping/` — Ingesta automatizada desde la PNDA con Apache Spark

Proceso de **web scraping** que descubre, selecciona, descarga y aterriza el dataset de
salud elegido (Exámenes de Laboratorio de Consulta Externa — Enfermedad Renal, EsSalud)
**sin descargar ningún CSV a mano**: todo el HTTP lo hacen los ejecutores de Spark y el
resultado queda como **Parquet en HDFS**.

Dataset objetivo: id CKAN `d9636e10-f386-48de-8206-54ac70e0fdc1`
→ `hdfs://master:9000/parquet/pnda_erc` (particionado por `anio_mes`).

| Fichero | Qué es |
|---|---|
| `scraping_pnda.py` | el job (descubrimiento → selección → extracción → landing Parquet + linaje) |
| `verificar_parquet.py` | verificación independiente: conteo, esquema, particiones y control de columnas |
| `verificar_evidencias.sh` | regenera `evidencias/salidas/10_scraping_verificacion.txt` |
| `linaje_<timestamp>.json` | linaje de la última ejecución (URLs, bytes, filas, sha256, esquema, particiones, tiempos) |

---

## 1. Flujo (descubrimiento → selección → extracción → landing)

```
                        ┌─────────────────────────────────────────────┐
  DRIVER (master)       │  ETAPA 1 · DESCUBRIMIENTO                   │
  ───────────────       │                                             │
  GET package_list ───► │  3.652 slugs  ──► pre-filtro local          │
  (1 request, 1,7 s)    │  (53 palabras clave de salud, sin acentos)  │
                        │            └──► 313 slugs candidatos        │
                        └────────────────────┬────────────────────────┘
                                             │ sc.parallelize(slugs, 15)
                                             ▼
   EJECUTORES (slave1/slave2)   mapPartitions(consultar_paquetes)
   ─────────────────────────    urllib + ThreadPool(4) por partición
                                GET package_show?id=<slug>  ── 313 requests
                                normaliza result (lista de 1) · reintentos/backoff
                                             │
                                             ▼
                        ┌─────────────────────────────────────────────┐
                        │  ETAPA 2 · SELECCIÓN                        │
                        │  catálogo de salud con CSV: 234 datasets    │
                        │  filtra id == d9636e10-…-54ac70e0fdc1       │
                        │  package_show del elegido → 4 recursos:     │
                        │    2 CSV de datos ✔   .xlsx + .docx ✘       │
                        └────────────────────┬────────────────────────┘
                                             │ sc.parallelize(urls, 2)
                                             ▼
   EJECUTORES                   flatMap(descargar_y_parsear)
   ──────────                   GET del CSV · sha256 · csv.reader(';')
                                parseo fila a fila (streaming, sin cargar el
                                archivo entero) · mapeo POR NOMBRE de columna
                                             │
                                             ▼
                        ┌─────────────────────────────────────────────┐
                        │  ETAPA 3 · EXTRACCIÓN                       │
                        │  139.161 filas · 57,37 MB · 26/28 columnas  │
                        └────────────────────┬────────────────────────┘
                                             ▼
                        ┌─────────────────────────────────────────────┐
                        │  ETAPA 4 · LANDING                          │
                        │  DataFrame tipado (30 cols) → Parquet snappy│
                        │  /parquet/pnda_erc/anio_mes=YYYY-MM/        │
                        │  59 particiones · 60 ficheros · 139.161 fil.│
                        │  + linaje_<ts>.json                         │
                        └─────────────────────────────────────────────┘
```

Etapas medidas en la ejecución registrada (`linaje_20261213T182714.json`):

| Etapa | Tiempo | Detalle |
|---|---|---|
| 1a. `package_list` | **1,74 s** | 3.652 datasets, 283.529 bytes, HTTP 200 |
| 1b. `package_show` × 313 | **29,84 s** | 15 particiones × 4 hilos, 2 fallos aislados |
| 2. Selección | **1,69 s** | 234 datasets de salud con CSV → 1 elegido |
| 3. Extracción | **13,38 s** | 2 tareas, 57,37 MB descargados y parseados |
| 4. Escritura Parquet | **8,03 s** | 59 particiones `anio_mes` |
| Verificación (relectura) | **2,77 s** | `count()` sobre el Parquet |
| **Total del job** | **71,5 s** | `spark-submit` completo, driver + 2 workers |

---

## 2. Comandos exactos (los que se ejecutaron)

```bash
cd /home/arbues/macrodatos/exam_final

# intérprete de Python del driver y de los ejecutores (ver pitfall 3)
PY=/home/arbues/.local/share/uv/python/cpython-3.11-linux-x86_64-gnu/bin/python3.11

# 1) scraping completo: PNDA -> Parquet en HDFS (71,5 s medidos)
PYSPARK_DRIVER_PYTHON=$PY bash cluster/bin/cluster.sh nodo master spark-submit \
  --master spark://master:7077 --executor-memory 1g --total-executor-cores 4 \
  --conf spark.pyspark.python=$PY --conf spark.pyspark.driver.python=$PY \
  /home/arbues/macrodatos/exam_final/code/scraping/scraping_pnda.py \
  > evidencias/salidas/10_scraping.txt 2>&1

# 2) verificación + evidencias (regenera el fichero de evidencia)
bash code/scraping/verificar_evidencias.sh

# 3) inspección rápida del landing
bash cluster/bin/cluster.sh nodo master hdfs dfs -ls -R /parquet/pnda_erc | head
```

Salida esperada al final del job:

```
  filas por CSV: 139161 | filas en Parquet: 139161 | diferencia: 0
  particiones anio_mes: 59  (de 2020-01 a 2024-11)
SCRAPING PNDA OK
```

---

## 3. Pitfalls medidos (y cómo los resuelve el código)

1. **WAF del portal (`Server: CW`) exige User-Agent de navegador.**
   Sin `User-Agent` de navegador la API responde **HTTP 418** (medido con `curl/8.5.0`);
   con UA de Chrome, **HTTP 200**. Todo el HTTP del job va con `CABECERAS["User-Agent"]`
   de Chrome 120 y reintentos con backoff exponencial (1,8^n) ante 301/403/408/418/429/5xx.
2. **`package_search` no es usable**: responde **301 → `/salud`** (reescribe la ruta y
   pierde el parámetro `q`), y con parámetros Solr devuelve 404 con HTML. La ruta que
   funciona es `package_list` (3.652 slugs) → filtro local → `package_show?id=<slug>`.
3. **`package_show` devuelve `result` como LISTA de un elemento** en este portal: el job
   lo normaliza (`result[0]`).
4. **Python 3.14 rompe PySpark 3.5.8**: el intérprete del sistema es 3.14 y al serializar
   las funciones de los RDD falla con `_pickle.PicklingError: RecursionError: Stack
   overflow`. Solución: driver **y** ejecutores con el CPython 3.11 gestionado por `uv`
   (`--conf spark.pyspark.python=…`, `--conf spark.pyspark.driver.python=…`).
5. **Los dos CSV no comparten esquema ni orden de columnas**: el de `202001-202404` trae
   26 columnas; el de `202405-202411` trae 28 (inserta `DIFERIMIENTO_1` **en medio**,
   tras `FEC_RESULTADO_1`, y añade `DIFERIMIENTO_2` al final). Si se leyera el directorio
   con `spark.read.csv(..., mergeSchema=true)` Spark mezclaría **por posición** y la
   segunda mitad de las filas quedaría corrida. Aquí cada archivo se parsea con **su
   propia cabecera** y se mapea **por nombre** a un esquema fijo (30 columnas). Control:
   `creatinina en PROCEDIMIENTO_1 = 90.804` + `en PROCEDIMIENTO_2 = 48.357` = **139.161**
   = total de filas, y `DIFERIMIENTO_1/2` no nulos = **23.812** (exactamente el 2.º CSV).
6. **La pareja (PROCEDIMIENTO_i, RESULTADO_i) no está ordenada**: la creatinina aparece
   en la columna 1 en 90.804 filas y en la 2 en 48.357. El landing **no reordena ni
   renombra nada**: el ELT posterior extrae por nombre de procedimiento.

---

## 4. Evidencias

| Fichero | Contenido |
|---|---|
| `evidencias/salidas/10_scraping.txt` | salida completa del `spark-submit` (4 etapas, esquema, resumen) |
| `evidencias/salidas/10_scraping_verificacion.txt` | `hdfs dfs -ls -R`/`-du`/`-count`, `count()` desde Parquet, `printSchema`, conteo por partición, control de columnas, SQL equivalente, cuadre con los CSV crudos y prueba del WAF (418 vs 200) |
| `code/scraping/linaje_20261213T182714.json` | linaje máquina-legible de la ejecución |

Números certificados: **139.161 filas** en HDFS = 115.349 + 23.812 de los dos CSV
(**diferencia 0**), **59 particiones** `anio_mes` (2020-01 → 2024-11), **60 ficheros** (59 Parquet + `_SUCCESS`),
**6,7 MB** lógicos (13,4 MB contando la réplica), sha256 de los dos CSV idénticos a los de
`docs/01-dataset.md`.
