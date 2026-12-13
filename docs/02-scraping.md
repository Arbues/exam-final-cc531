# 02 — Ingesta automatizada (web scraping con Spark) desde la PNDA

**Equipo:** Pezo Sergio + Pérez Arbués · **Curso:** CC531 Análisis en Macrodatos (UNI, 2026-2)
**Fecha de este informe:** 13-dic-2026 · **Estado:** implementado y ejecutado en el clúster de 3 nodos.

Este documento describe el **proceso automatizado de web scraping** que exige el examen:
identificar, extraer y cargar la información **directamente desde la Plataforma Nacional de
Datos Abiertos (PNDA)**, sin descargar los CSV a mano. Todo lo que sigue está respaldado por
ficheros de evidencia del repositorio y por el linaje que genera el propio job.

| Artefacto | Ruta |
|---|---|
| Job de scraping (PySpark) | `code/scraping/scraping_pnda.py` |
| Verificación independiente | `code/scraping/verificar_parquet.py` |
| Regenerador de evidencias | `code/scraping/verificar_evidencias.sh` |
| Salida completa del job | `evidencias/salidas/10_scraping.txt` |
| Evidencia de verificación | `evidencias/salidas/10_scraping_verificacion.txt` |
| Linaje (máquina-legible) | `code/scraping/linaje_20261213T182714.json` |
| Landing en HDFS | `hdfs://master:9000/parquet/pnda_erc/` (particionado por `anio_mes`) |

---

## 1. Objetivo y alcance

La consigna pide un proceso **automático**, no una descarga manual: el sistema debe
**descubrir** qué datasets de salud ofrece el portal, **seleccionar** el que se usará,
**extraer** sus datos por HTTP y **cargarlos** en el lago de datos del clúster.
El resultado de la carga es la capa *raw/landing* del ELT posterior (limpieza, unpivot de
`PROCEDIMIENTO_1/2`, modelo analítico y MLlib).

El dataset objetivo (elegido y justificado en `docs/01-dataset.md`) es:

> **Exámenes de Laboratorio de Consulta Externa de Pacientes Diagnosticados con Patologías
> Relacionadas a Enfermedad Renal — EsSalud**, id CKAN
> `d9636e10-f386-48de-8206-54ac70e0fdc1`, publicado 31/05/2024, licencia ODC-BY.

Lo que el proceso **no** hace: no usa ficheros de `data/raw/` (esa carpeta existe solo como
descarga manual de contraste usada en `docs/01-dataset.md`). El job se alimenta únicamente de
la API y de las URLs de recursos de la PNDA.

---

## 2. Arquitectura del proceso

El job se ejecuta en el clúster de 3 nodos ya montado para el examen:

```
master   127.0.1.11   NameNode + SecondaryNameNode + Spark Master (driver)
slave1   127.0.1.12   DataNode + Spark Worker (1 executor)
slave2   127.0.1.13   DataNode + Spark Worker (1 executor)
HDFS     hdfs://master:9000        Spark  spark://master:7077 (standalone)
Spark 3.5.8 · Hadoop 3.3.6 · CPython 3.11 · 1 g de memoria por executor · 4 cores totales
```

El driver corre **dentro** del nodo `master` (namespace de UTS/montaje propio, resuelve a sus
pares por nombre) mediante el wrapper del clúster:

```bash
bash cluster/bin/cluster.sh nodo master spark-submit --master spark://master:7077 ...
```

Las cuatro etapas y quién las ejecuta:

| Etapa | Dónde corre | Paralelismo | Qué hace |
|---|---|---|---|
| 1. Descubrimiento | driver + ejecutores | `sc.parallelize(slugs, 15)` → `mapPartitions` con pool de 4 hilos | `package_list`, pre-filtro por palabras clave y `package_show` de cada candidato |
| 2. Selección | driver | 1 request | filtra el catálogo por id CKAN y elige los recursos `format=csv` |
| 3. Extracción | ejecutores | `sc.parallelize(urls, 2)` → `flatMap` (1 tarea por CSV) | descarga HTTP, sha256 y parseo `;` fila a fila |
| 4. Landing | ejecutores + NameNode | `repartition(4)` + `partitionBy(anio_mes)` | Parquet snappy en HDFS y JSON de linaje |

```
package_list (3.652)  →  filtro 53 keywords  →  313 candidatos
      →  package_show × 313 (Spark, 15 particiones × 4 hilos)  →  234 datasets de salud con CSV
      →  selección por id  →  2 CSV de datos (de 4 recursos)
      →  descarga + parseo por nombre de columna  →  139.161 filas
      →  Parquet /parquet/pnda_erc/anio_mes=YYYY-MM/  (59 particiones)
```

---

## 3. Decisiones de diseño

### 3.1 Descubrimiento con `package_list` en vez de `package_search`

La API documentada `package_search?q=…` **no funciona** en este portal: el WAF responde
**301 → `/salud`** y pierde el parámetro `q`; con parámetros Solr (`fq=…`) devuelve **404 con
HTML**. Está medido y pegado en la evidencia (`--- 6. WAF del portal`). La ruta que sí
funciona —y que el job implementa— es:

1. `GET /api/3/action/package_list` → **3.652 slugs** (283.529 bytes, HTTP 200, 1,74 s).
2. Pre-filtro **local** por 53 palabras clave de salud (comparación sin acentos vía
   `unicodedata`, porque los slugs llevan tildes) → **313 slugs candidatos**.
3. `GET /api/3/action/package_show?id=<slug>` para cada candidato, **en paralelo dentro de
   Spark** → título, organización, licencia, recursos y tamaños.
4. Segundo filtro sobre los **metadatos** ya descargados (organización del sector salud o
   palabras clave en título/descripción) → **234 datasets de salud con recursos CSV**.

Se prefiere el pre-filtro por slug antes de los `package_show` por coste: 3.652 llamadas HTTP
serían ~10× más caras que 313, y el filtro es puramente local (sin red).

### 3.2 Por qué el descubrimiento está dentro de Spark y no en un script secuencial

`urllib` es bloqueante; el coste de esta etapa es latencia de red (≈0,8 s por petición), no
CPU. El job reparte los 313 slugs en **15 particiones** y dentro de cada partición lanza un
pool de **4 hilos**; con 4 cores en el clúster corren 4 tareas a la vez → hasta 16 peticiones
concurrentes. Medido: **29,8 s** para los 313 `package_show`, frente a hacerlas una tras otra,
que sumaría la latencia de cada petición sin aprovechar concurrencia. Los 2 paquetes que no respondieron
tras 4 reintentos se registran con su campo `error` y **no abortan el job** (aislamiento por
tarea, `try/except` por paquete).

### 3.3 Parseo en memoria y mapeo POR NOMBRE de columna

Los CSV se descargan a memoria (57,37 MB entre los dos), se calcula su `sha256` y se parsean
**fila a fila** con `csv.reader(delimiter=';')` como generador: nunca se materializa el
archivo completo ni se escribe a disco intermedio. Cada fila se convierte en una tupla con el
orden del esquema fijo, buscando cada valor **por nombre de columna** (`DIFERIMIENTO_1`,
`RESULTADO_2`, …), no por posición.

Esto es crítico porque los dos CSV **no comparten esquema**:

| CSV | Columnas | Particularidad |
|---|---|---|
| `…202001_202404.csv` | 26 | orden base |
| `…202405_202411.csv` | 28 | inserta `DIFERIMIENTO_1` **entre** `FEC_RESULTADO_1` y `PROCEDIMIENTO_1`, y añade `DIFERIMIENTO_2` al final |

Si el directorio se leyera con `spark.read.csv(dir, mergeSchema=true)`, Spark alinearía **por
posición** y las 23.812 filas del segundo archivo quedarían corridas (con `PROCEDIMIENTO_1`
sin ningún `CREATININA`, por ejemplo). El control de alineación del landing lo demuestra en
positivo:

```
creatinina en PROCEDIMIENTO_1 : 90804
creatinina en PROCEDIMIENTO_2 : 48357
suma creatinina 1+2           : 139161   (total filas 139161) -> OK
glucosa    en PROCEDIMIENTO_1 : 48357
glucosa    en PROCEDIMIENTO_2 : 90804
DIFERIMIENTO_1/2 no nulos     : 23812 de 139161  (= exactamente el 2.º CSV)
```

Es decir: **cada fila trae creatinina en una de las dos columnas de procedimiento y glucosa en
la otra**, y la suma de ambas columnas coincide exactamente con el total. Además, el landing
**no reordena ni renombra** la pareja `(PROCEDIMIENTO_i, RESULTADO_i)`: el ELT posterior
extrae por nombre de procedimiento (`CASE WHEN upper(PROCEDIMIENTO_1) LIKE '%CREATININA%'`).

### 3.4 Esquema explícito y tipado

Se declara el esquema a mano (`StructType`, 30 columnas) en vez de dejar que Spark lo infiera
de las primeras filas: `EDAD_PACIENTE` y `EDAD_MEDICO` como `int`, `RESULTADO_1/2` como
`double`, el resto `string` (códigos CIE-10, ubigeos y fechas `YYYYMMDD` se conservan como
texto a propósito para no perder ceros a la izquierda). Los valores no parseables se envían a
`null` en lugar de romper la tarea.

### 3.5 Particionado del landing por fecha de muestra

La partición `anio_mes` se deriva de `FECHA_MUESTRA` (`YYYYMMDD` → `YYYY-MM`). Se eligió esa
columna —y no `FECHA_CORTE` (que solo tiene 2 valores) ni la fecha del archivo— porque es la
que usa el negocio: el ELT y el análisis temporal (evolución mensual de creatinina por
estadio) filtran por fecha de toma de muestra. Resultado: **59 particiones**, de `anio_mes=2020-01`
a `anio_mes=2024-11`.

Consecuencia interesante y verificada: las particiones **no** equivalen a los archivos. El
segundo CSV contiene muestras desde 2024-03-18 (antes de su periodo nominal 05/2024), así que
`anio_mes=2024-03` (4.604 filas) y `2024-04` (4.599) mezclan filas de los dos ficheros; el
`archivo_origen` de cada fila permite auditarlo.

### 3.6 Linaje como artefacto de primera clase

Cada ejecución escribe `code/scraping/linaje_<timestamp>.json` con: URLs consultadas, códigos
HTTP, bytes, `sha256` y filas por archivo, esquema final, filas por partición, nulos por
columna, tiempos por etapa y la versión de Spark/Python de driver y ejecutores. Ese JSON es la
fuente de todos los números de este documento y de `code/scraping/README.md`.

---

## 4. El WAF de la PNDA (comportamiento medido)

El portal sirve detrás de un WAF (`Server: CW`). Comportamiento comprobado desde el nodo
`master` y reproducible con `code/scraping/verificar_evidencias.sh`:

| Petición | Resultado medido |
|---|---|
| `package_list` con el UA por defecto de `curl` | **HTTP 418** (bloqueo de bot) |
| `package_list` con UA de Chrome 120 | **HTTP 200**, 283.529 bytes, 1,60 s |
| `package_search?q=salud` (con UA de navegador) | **301 → `/salud`** (pierde `q`) |
| `package_show?id=<slug>` (con UA de navegador) | **HTTP 200**, 15.330 bytes |
| CSV de recurso (con UA de navegador) | **HTTP 200**, 49.791.254 y 10.368.496 bytes |

Consecuencias implementadas:

- `User-Agent` de navegador real + `Accept`/`Accept-Language` en **todo** el HTTP del job.
- Reintentos con **backoff exponencial** (1,8^n + jitter) ante 301/302/403/408/418/429/5xx y
  errores de socket; 4–5 intentos según la etapa. Un fallo definitivo se registra, no revienta
  el job.
- `package_show` devuelve `result` como **lista de un elemento** en este portal: se normaliza
  a objeto antes de leer recursos (`result[0]`).

---

## 5. Resultados de la ejecución (medidos)

Ejecución registrada: `app-20261213182716-0019`, 13-dic-2026 18:27 (-05).

### 5.1 Tiempos

| Etapa | Tiempo |
|---|---|
| `package_list` (1 request) | 1,74 s |
| `package_show` × 313 en Spark (15 particiones × 4 hilos) | 29,84 s |
| Selección del dataset y de sus recursos | 1,69 s |
| Extracción (descarga + parseo de 57,37 MB) | 13,38 s |
| Escritura Parquet (59 particiones) | 8,03 s |
| Relectura de verificación (`count()`) | 2,77 s |
| **Total del job (`spark-submit` completo)** | **71,5 s** |

### 5.2 Volumen

| Métrica | Valor |
|---|---|
| Datasets en el portal (`package_list`) | 3.652 |
| Slugs candidatos (pre-filtro) | 313 |
| `package_show` consultados / fallidos | 313 / 2 |
| Datasets de salud con CSV en el catálogo | 234 |
| Recursos del dataset elegido / CSV de datos | 4 / 2 |
| Bytes descargados por HTTP | 57,37 MB (47,485 + 9,888 MB) |
| Filas extraídas (CSV) | 139.161 (115.349 + 23.812) |
| Filas en HDFS (Parquet) | **139.161** |
| Diferencia CSV ↔ Parquet | **0** |
| Particiones `anio_mes` / ficheros en HDFS | 59 / 60 (59 Parquet + `_SUCCESS`) |
| Tamaño en HDFS | 6,7 MB lógicos (13,4 MB contando la réplica), 7.025.811 bytes |
| Rango temporal `FECHA_MUESTRA` | 20200102 → 20241130 (1.569 fechas) |
| Pacientes / diagnósticos distintos | 65.612 / 9 |

Cuadre: **139.161 filas** es exactamente la suma de los datos de los dos CSV
(115.349 + 23.812) y coincide con la cifra de `docs/01-dataset.md`. No hubo filas perdidas ni
duplicadas; el `sha256` de los dos archivos descargados por el job es idéntico al de la
descarga manual de contraste:

```
a803a58545d3d8f1f5dbfea27c95334f7d76c701dcffc2b48c00068b0b3d31c4  …202001_202404.csv
0bcd5a2a5c4e1a9a8ac800024b67414301f990a7113662f2779164cf9dbfc303  …202405_202411.csv
```

### 5.3 Esquema del landing (30 columnas)

```
FECHA_CORTE string · DEPARTAMENTO · PROVINCIA · DISTRITO · UBIGEO · RED · IPRESS
ID_PACIENTE · EDAD_PACIENTE int · SEXO_PACIENTE · EDAD_MEDICO int · ID_MEDICO
COD_DIAG · DIAGNOSTICO · AREA_HOSPITALARIA · SERVICIO_HOSPITALARIO
ACTIVIDAD_HOSPITALARIA · FECHA_MUESTRA · FEC_RESULTADO_1 · DIFERIMIENTO_1
PROCEDIMIENTO_1 · RESULTADO_1 double · UNIDADES_1 · FEC_RESULTADO_2 · DIFERIMIENTO_2
PROCEDIMIENTO_2 · RESULTADO_2 double · UNIDADES_2
archivo_origen string · anio_mes string (columna de partición)
```

`DIFERIMIENTO_1/2` quedan nulos en las 115.349 filas del primer CSV (esas columnas solo
existen en el segundo corte), tal como ya documentaba `docs/01-dataset.md` (82,89 % de nulos):
el landing lo refleja sin inventar valores.

---

## 6. Evidencias citadas

1. **Salida completa del job**: `evidencias/salidas/10_scraping.txt` (4 etapas, esquema,
   control de alineación, resumen y `SCRAPING PNDA OK`).
2. **Verificación**: `evidencias/salidas/10_scraping_verificacion.txt`, con
   `hdfs dfs -ls -R /parquet/pnda_erc | head`, `-du -s -h`, `-count`, `count()` desde Parquet,
   `printSchema`, conteo por partición, el control de columnas, el SQL equivalente, el cuadre
   con los CSV crudos y la prueba del WAF (418 sin UA / 200 con UA).
3. **Linaje**: `code/scraping/linaje_20261213T182714.json`.

---

## 7. Reproducibilidad

```bash
cd /home/arbues/macrodatos/exam_final
PY=/home/arbues/.local/share/uv/python/cpython-3.11-linux-x86_64-gnu/bin/python3.11

# scraping completo (idempotente: mode("overwrite") sobre /parquet/pnda_erc)
PYSPARK_DRIVER_PYTHON=$PY bash cluster/bin/cluster.sh nodo master spark-submit \
  --master spark://master:7077 --executor-memory 1g --total-executor-cores 4 \
  --conf spark.pyspark.python=$PY --conf spark.pyspark.driver.python=$PY \
  /home/arbues/macrodatos/exam_final/code/scraping/scraping_pnda.py \
  > evidencias/salidas/10_scraping.txt 2>&1

bash code/scraping/verificar_evidencias.sh      # regenera las evidencias
```

Nota sobre el intérprete: el Python del sistema en este entorno es 3.14 y **rompe PySpark
3.5.8** (al serializar las funciones de los RDD falla con `_pickle.PicklingError:
RecursionError: Stack overflow`). Por eso driver y ejecutores se fijan al CPython 3.11
gestionado por `uv`, ya presente en el entorno; no hay que instalar nada nuevo.

---

## 8. Limitaciones y riesgos asumidos

| Riesgo | Mitigación aplicada |
|---|---|
| El portal cambia de esquema/API o el WAF se endurece | Todo el HTTP tiene reintentos, UA de navegador y errores aislados por paquete; la etapa de descubrimiento no aborta por un 404 puntual |
| `package_search` caído | Se usa `package_list` + `package_show`, la ruta verificada en este portal |
| Cambio de esquema entre cortes del publicador (26 vs 28 columnas) | Parseo por nombre de columna y esquema fijo con `null` para las ausentes; control de alineación en cada ejecución |
| El publicador reemplaza un CSV (mismo nombre, otros datos) | `sha256` por archivo en el linaje; comparación con el hash de referencia de `docs/01-dataset.md` |
| Reparto de filas por partición desbalanceado (p. ej. `2020-04` con 29 filas) | Es real, no un error: la partición sigue la fecha de muestra; se documenta en el conteo por partición |
| Volumen pequeño (57 MB) → poca presión de paralelismo | La extracción usa una tarea por recurso (2) y la escritura `repartition(4)`; el cuello de botella real es la latencia HTTP del portal, no el clúster |
