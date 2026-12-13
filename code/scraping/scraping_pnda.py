#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scraping_pnda.py — Proceso automatizado de WEB SCRAPING con Apache Spark
sobre la Plataforma Nacional de Datos Abiertos del Perú (PNDA).

Flujo (4 etapas, todas dentro del job de Spark):

  1. DESCUBRIMIENTO  package_list (1 request al driver) -> pre-filtro local por
                     palabras clave de salud -> `sc.parallelize(slugs)` ->
                     `mapPartitions` que consulta `package_show?id=<slug>` con urllib
                     en paralelo dentro de cada partición (pool de hilos).
  2. SELECCIÓN       del catálogo de salud se queda el dataset objetivo por su
                     `id` CKAN; se relee su `package_show` y se eligen los recursos
                     de datos (format=csv), descartando diccionario/metadatos.
  3. EXTRACCIÓN      `sc.parallelize(urls_csv)` -> `flatMap` que descarga por HTTP,
                     calcula sha256 y parsea el CSV (';') en memoria, fila a fila
                     (streaming, sin materializar el archivo completo).
  4. LANDING         DataFrame tipado -> Parquet en HDFS particionado por `anio_mes`
                     de FECHA_MUESTRA + JSON de linaje en code/scraping/.

Uso (ver code/scraping/README.md):

  PYSPARK_DRIVER_PYTHON=<py311> bash cluster/bin/cluster.sh nodo master spark-submit \
      --master spark://master:7077 --executor-memory 1g --total-executor-cores 4 \
      --conf spark.pyspark.python=<py311> --conf spark.pyspark.driver.python=<py311> \
      /home/arbues/macrodatos/exam_final/code/scraping/scraping_pnda.py
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import random
import socket
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from pyspark import AccumulatorParam
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# --------------------------------------------------------------------------- #
# Configuración
# --------------------------------------------------------------------------- #
PNDA = "https://www.datosabiertos.gob.pe"
API = PNDA + "/api/3/action"

# Dataset objetivo: Exámenes de Laboratorio de Consulta Externa de Pacientes con
# Patologías Relacionadas a Enfermedad Renal (EsSalud), publicado en la PNDA.
ID_OBJETIVO = "d9636e10-f386-48de-8206-54ac70e0fdc1"

SALIDA_HDFS = "hdfs://master:9000/parquet/pnda_erc"
COL_PARTICION = "anio_mes"

DIR_SCRIPT = os.path.dirname(os.path.abspath(__file__))

# El WAF del portal (Server: CW) responde HTTP 418 a cualquier agente que no sea
# un navegador: hay que enviar User-Agent de navegador real (medido, ver README).
UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)
CABECERAS = {
    "User-Agent": UA,
    "Accept": "application/json,text/csv,text/plain,*/*;q=0.8",
    "Accept-Language": "es-PE,es;q=0.9,en;q=0.8",
    "Connection": "close",
}

# Palabras clave para el pre-filtro de slugs (se comparan sin acentos).
KEYWORDS_SALUD = [
    "salud", "mortalidad", "nacid", "vacun", "epidemi", "nutric", "hospital",
    "atencion", "enferm", "cancer", "oncol", "mental", "dialisis", "hemodialisis",
    "anemia", "dengue", "diabetes", "hipertension", "obesidad", "renal",
    "creatinina", "glucosa", "laboratorio", "medic", "paciente", "diagnostic",
    "morbilidad", "incidencia", "prevalencia", "tuberculosis", "malaria",
    "neumonia", "gestante", "embaraz", "recien", "neonat", "infantil",
    "adolescente", "discapacidad", "essalud", "minsa", "susalud", "fissal",
    "ipress", "defuncion", "fallecid", "suicid", "desnutric", "lactancia",
    "inmunizacion", "vigilancia", "consulta-externa", "examenes",
]

# Organizaciones del sector salud en la PNDA (segundo filtro, sobre metadatos).
ORGS_SALUD = ("essalud", "minsa", "ministerio de salud", "susalud", "fissal",
              "instituto nacional de salud", "cenan", "insnsb", "inen", "diresa",
              "diris", "gobierno regional", "sistema nacional de salud")

# Esquema del landing: se declara explícito para que el Parquet quede tipado
# (no se deja la inferencia de Spark al azar de las primeras filas).
TIPOS = {
    "EDAD_PACIENTE": IntegerType(),
    "EDAD_MEDICO": IntegerType(),
    "RESULTADO_1": DoubleType(),
    "RESULTADO_2": DoubleType(),
}
COLS = [
    "FECHA_CORTE", "DEPARTAMENTO", "PROVINCIA", "DISTRITO", "UBIGEO", "RED",
    "IPRESS", "ID_PACIENTE", "EDAD_PACIENTE", "SEXO_PACIENTE", "EDAD_MEDICO",
    "ID_MEDICO", "COD_DIAG", "DIAGNOSTICO", "AREA_HOSPITALARIA",
    "SERVICIO_HOSPITALARIO", "ACTIVIDAD_HOSPITALARIA", "FECHA_MUESTRA",
    "FEC_RESULTADO_1", "DIFERIMIENTO_1", "PROCEDIMIENTO_1", "RESULTADO_1",
    "UNIDADES_1", "FEC_RESULTADO_2", "DIFERIMIENTO_2", "PROCEDIMIENTO_2",
    "RESULTADO_2", "UNIDADES_2",
]
ESQUEMA = StructType(
    [StructField(c, TIPOS.get(c, StringType()), True) for c in COLS]
    + [
        StructField("archivo_origen", StringType(), True),
        StructField(COL_PARTICION, StringType(), True),
    ]
)

# Estadísticas por archivo descargado (se llenan desde los ejecutores).
ESTADISTICAS: "AcumuladorStats" = None  # type: ignore[assignment]


class AcumuladorStats(AccumulatorParam):
    """Acumulador que junta un dict de estadísticas por cada archivo descargado."""

    def zero(self, value):
        return []

    def addInPlace(self, acc, valor):
        acc.extend(valor)
        return acc


# --------------------------------------------------------------------------- #
# Utilidades HTTP
# --------------------------------------------------------------------------- #
def _sin_acentos(texto: str) -> str:
    return "".join(
        c for c in unicodedata.normalize("NFD", (texto or "").lower())
        if unicodedata.category(c) != "Mn"
    )


def bajar(url: str, timeout: int = 120, reintentos: int = 5, backoff: float = 1.8):
    """GET con User-Agent de navegador, reintentos y backoff exponencial.

    Lanza RuntimeError si agota los reintentos. Devuelve un dict con los bytes y
    las métricas de la descarga (status, tamaño, tiempo, nº de intentos).
    """
    ultimo_error = None
    for intento in range(1, reintentos + 1):
        t0 = time.time()
        try:
            peticion = urllib.request.Request(url, headers=CABECERAS)
            with urllib.request.urlopen(peticion, timeout=timeout) as respuesta:
                datos = respuesta.read()
                tipo = respuesta.headers.get("Content-Type", "")
                return {
                    "url": url,
                    "url_final": respuesta.geturl(),
                    "status": respuesta.status,
                    "bytes": len(datos),
                    "tipo": tipo,
                    "segundos": round(time.time() - t0, 3),
                    "intentos": intento,
                    "datos": datos,
                }
        except urllib.error.HTTPError as exc:
            ultimo_error = "HTTP %s en %s" % (exc.code, url)
            # 301/302 son el WAF reescribiendo la ruta; 403/418/429 bloqueo de bot
            if exc.code not in (301, 302, 403, 408, 418, 429) and exc.code < 500:
                raise RuntimeError(ultimo_error) from exc
        except (urllib.error.URLError, socket.timeout, TimeoutError,
                ConnectionError, OSError) as exc:
            ultimo_error = "%s: %s" % (type(exc).__name__, exc)
        if intento < reintentos:
            time.sleep(backoff ** intento + random.random() * 0.4)
    raise RuntimeError("reintentos agotados (%s)" % ultimo_error)


def _json_ckan(respuesta: dict) -> dict:
    payload = json.loads(respuesta["datos"].decode("utf-8"))
    if not payload.get("success", True):
        raise RuntimeError("CKAN success=false: %s" % payload.get("error"))
    return payload


def _normalizar_paquete(payload: dict):
    """`package_show` en este portal devuelve `result` como LISTA de un elemento."""
    resultado = payload.get("result")
    if isinstance(resultado, list):
        resultado = resultado[0] if resultado else None
    return resultado


def _mb(texto) -> float:
    """'47.48 MB' -> 47.48 ; '12.39 KB' -> 0.0121 ; None si no se puede."""
    if not texto:
        return 0.0
    partes = str(texto).replace(",", ".").split()
    try:
        valor = float(partes[0])
    except (ValueError, IndexError):
        return 0.0
    unidad = partes[1].upper() if len(partes) > 1 else "MB"
    factor = {"B": 1 / 1048576, "KB": 1 / 1024, "MB": 1.0, "GB": 1024.0}.get(unidad, 1.0)
    return float(round(valor * factor, 4))


def _es_recurso_csv(recurso: dict) -> bool:
    formato = (recurso.get("format") or "").strip().lower().strip(". ")
    url = (recurso.get("url") or "").lower().split("?")[0]
    return formato == "csv" or url.endswith(".csv")


# --------------------------------------------------------------------------- #
# ETAPA 1 — descubrimiento (se ejecuta DENTRO de los ejecutores)
# --------------------------------------------------------------------------- #
CAMPOS_PAQUETE = ("slug", "id", "titulo", "organizacion", "sector_salud",
                  "licencia", "publicado", "n_recursos", "n_csv", "mb_datos",
                  "url_dataset", "error")


def consultar_paquetes(slugs):
    """mapPartitions: resuelve `package_show` de cada slug con hilos (I/O).

    urllib es bloqueante, así que dentro de cada partición se lanza un pool de
    hilos pequeño: con 4 particiones x 4 hilos se logran ~16 peticiones
    concurrentes sin saturar el portal.
    """
    hilos = int(os.environ.get("PNDA_HILOS_PARTICION", "4"))

    def uno(slug):
        fila = dict.fromkeys(CAMPOS_PAQUETE)
        fila.update(slug=slug, sector_salud=False, n_recursos=0, n_csv=0, mb_datos=0.0)
        url = "%s/package_show?id=%s" % (API, urllib.parse.quote(slug, safe=""))
        try:
            paquete = _normalizar_paquete(_json_ckan(bajar(url, timeout=45, reintentos=4)))
            if not paquete:
                fila["error"] = "result vacío"
                return fila
            recursos = paquete.get("resources") or []
            csvs = [r for r in recursos if _es_recurso_csv(r)]
            titulo = paquete.get("title") or ""
            # en este portal `organization.title` viene vacío: se cae a author/maintainer
            org = (((paquete.get("organization") or {}).get("title")
                    or paquete.get("author") or paquete.get("maintainer") or ""))
            descripcion = paquete.get("notes") or ""
            texto = _sin_acentos(" ".join([titulo, org, descripcion, slug]))
            sector = any(o in _sin_acentos(org) for o in ORGS_SALUD) or any(
                k in texto for k in KEYWORDS_SALUD
            )
            fila.update(
                id=paquete.get("id"),
                titulo=titulo,
                organizacion=org,
                sector_salud=bool(sector),
                licencia=paquete.get("license_title") or paquete.get("license_id"),
                publicado=paquete.get("metadata_created"),
                n_recursos=len(recursos),
                n_csv=len(csvs),
                mb_datos=float(round(sum((_mb(r.get("size")) for r in recursos), 0.0), 4)),
                url_dataset="%s/dataset/%s" % (PNDA, urllib.parse.quote(slug)),
            )
        except Exception as exc:  # noqa: BLE001 — un paquete caído no debe tumbar el job
            fila["error"] = ("%s: %s" % (type(exc).__name__, exc))[:220]
        return fila

    with ThreadPoolExecutor(max_workers=hilos) as pool:
        for fila in pool.map(uno, slugs):
            yield fila


# --------------------------------------------------------------------------- #
# ETAPA 3 — extracción (se ejecuta DENTRO de los ejecutores)
# --------------------------------------------------------------------------- #
def descargar_y_parsear(url):
    """flatMap: descarga el CSV por HTTP y lo emite fila a fila (streaming)."""
    respuesta = bajar(url, timeout=300, reintentos=4)
    datos = respuesta["datos"]
    sha256 = hashlib.sha256(datos).hexdigest()
    archivo = urllib.parse.unquote(url.rsplit("/", 1)[-1])
    lector = csv.reader(io.StringIO(datos.decode("utf-8-sig")), delimiter=";")
    cabecera = [c.strip() for c in next(lector)]
    filas = 0
    for valores in lector:
        if not valores or all(not v.strip() for v in valores):
            continue
        fila = dict(zip(cabecera, valores))
        fila["archivo_origen"] = archivo
        filas += 1
        yield fila
    if ESTADISTICAS is not None:
        ESTADISTICAS.add([{
            "archivo": archivo,
            "url": url,
            "status": respuesta["status"],
            "content_type": respuesta["tipo"],
            "bytes": respuesta["bytes"],
            "mb": round(respuesta["bytes"] / 1048576, 3),
            "segundos_descarga": respuesta["segundos"],
            "intentos": respuesta["intentos"],
            "sha256": sha256,
            "filas": filas,
            "columnas": len(cabecera),
        }])


def _a_tupla(fila):
    """dict del CSV -> tupla en el orden del esquema, con cast y `anio_mes`."""
    salida = []
    for col in COLS:
        valor = fila.get(col)
        if valor is None:
            salida.append(None)
            continue
        valor = valor.strip()
        if valor == "":
            salida.append(None)
            continue
        if col in ("EDAD_PACIENTE", "EDAD_MEDICO"):
            try:
                salida.append(int(float(valor)))
            except ValueError:
                salida.append(None)
        elif col in ("RESULTADO_1", "RESULTADO_2"):
            try:
                salida.append(float(valor))
            except ValueError:
                salida.append(None)
        else:
            salida.append(valor)
    fecha = (fila.get("FECHA_MUESTRA") or "").strip()
    if len(fecha) >= 6 and fecha[:6].isdigit():
        anio_mes = "%s-%s" % (fecha[:4], fecha[4:6])
    else:
        anio_mes = "desconocido"
    salida.extend([fila.get("archivo_origen"), anio_mes])
    return tuple(salida)


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main(argv=None):
    parser = argparse.ArgumentParser(description="Scraping PNDA -> Parquet en HDFS")
    parser.add_argument("--salida", default=SALIDA_HDFS, help="ruta HDFS de salida")
    parser.add_argument("--max-slugs", type=int, default=0,
                        help="límite de slugs a consultar (0 = todos los candidatos)")
    parser.add_argument("--linaje", default="", help="ruta del JSON de linaje")
    args = parser.parse_args(argv)

    global ESTADISTICAS
    inicio = time.time()
    marca = datetime.now().astimezone()
    tiempos = {}

    spark = (
        SparkSession.builder.appName("pnda-scraping-erc")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    ESTADISTICAS = sc.accumulator([], AcumuladorStats())
    log = lambda *a: print(*a, flush=True)  # noqa: E731

    log("=" * 78)
    log("SCRAPING PNDA -> PARQUET HDFS  |  dataset objetivo:", ID_OBJETIVO)
    log("Spark %s | master %s | app %s" % (spark.version, sc.master, sc.applicationId))
    log("Python driver: %s | ejecutores con: %s"
        % (sys.version.split()[0], os.environ.get("PYSPARK_PYTHON", "?")))
    log("=" * 78)

    # ---------------- ETAPA 1: descubrimiento ------------------------------- #
    t0 = time.time()
    catalogo_url = "%s/package_list" % API
    respuesta = bajar(catalogo_url, timeout=120)
    slugs = _json_ckan(respuesta)["result"]
    t_lista = time.time() - t0
    log("\n[1/4] DESCUBRIMIENTO")
    log("  package_list: %d datasets en el portal (HTTP %d, %.2f s, %d bytes)"
        % (len(slugs), respuesta["status"], respuesta["segundos"], respuesta["bytes"]))

    candidatos = sorted({s for s in slugs if any(k in _sin_acentos(s) for k in KEYWORDS_SALUD)})
    if args.max_slugs:
        candidatos = candidatos[: args.max_slugs]
    log("  pre-filtro por %d palabras clave de salud: %d slugs candidatos"
        % (len(KEYWORDS_SALUD), len(candidatos)))

    t0 = time.time()
    particiones = max(4, min(16, len(candidatos) // 20 or 4))
    rdd_catalogo = sc.parallelize(candidatos, particiones).mapPartitions(consultar_paquetes)
    df_catalogo = spark.createDataFrame(rdd_catalogo, schema=StructType([
        StructField("slug", StringType()), StructField("id", StringType()),
        StructField("titulo", StringType()), StructField("organizacion", StringType()),
        StructField("sector_salud", BooleanType()), StructField("licencia", StringType()),
        StructField("publicado", StringType()), StructField("n_recursos", IntegerType()),
        StructField("n_csv", IntegerType()), StructField("mb_datos", DoubleType()),
        StructField("url_dataset", StringType()), StructField("error", StringType()),
    ])).cache()
    total_catalogo = df_catalogo.count()
    con_error = df_catalogo.filter(F.col("error").isNotNull()).count()
    salud = df_catalogo.filter(F.col("sector_salud") & (F.col("n_csv") > 0))
    n_salud = salud.count()
    t_catalogo = time.time() - t0
    log("  package_show consultados en Spark: %d (de %d); fallidos: %d"
        % (total_catalogo, len(candidatos), con_error))
    log("  datasets de SALUD con recursos CSV: %d  [%.1f s, %d particiones, %d hilos/partición]"
        % (n_salud, t_catalogo, particiones, int(os.environ.get("PNDA_HILOS_PARTICION", "4"))))
    log("  top 5 por volumen declarado:")
    for fila in (salud.orderBy(F.col("mb_datos").desc()).select(
            "id", "titulo", "organizacion", "n_csv", "mb_datos").limit(5).collect()):
        log("    - %s | %s | %s CSV | %.2f MB" % (fila["titulo"][:58],
                                                  fila["organizacion"] or "-",
                                                  fila["n_csv"], fila["mb_datos"]))
    tiempos["descubrimiento_package_list_s"] = round(t_lista, 3)
    tiempos["descubrimiento_package_show_s"] = round(t_catalogo, 3)

    # ---------------- ETAPA 2: selección ------------------------------------ #
    t0 = time.time()
    log("\n[2/4] SELECCIÓN DEL DATASET OBJETIVO")
    elegido = salud.filter(F.col("id") == ID_OBJETIVO).collect()
    if not elegido:
        raise SystemExit(
            "ERROR: el dataset %s no aparece entre los %d de salud descubiertos."
            % (ID_OBJETIVO, n_salud))
    elegido = elegido[0]
    log("  elegido: %s" % elegido["titulo"])
    log("  id=%s | org=%s | %.2f MB declarados | %d recursos CSV"
        % (elegido["id"], elegido["organizacion"], elegido["mb_datos"], elegido["n_csv"]))

    url_pkg = "%s/package_show?id=%s" % (API, urllib.parse.quote(elegido["slug"], safe=""))
    paquete = _normalizar_paquete(_json_ckan(bajar(url_pkg, timeout=120)))
    recursos = paquete.get("resources") or []
    csvs = [r for r in recursos if _es_recurso_csv(r)]
    log("  recursos del paquete: %d (CSV de datos: %d; el resto: diccionario/metadatos)"
        % (len(recursos), len(csvs)))
    for r in recursos:
        log("    [%s] %-6s %s" % ("CSV" if _es_recurso_csv(r) else " -- ", r.get("format"),
                                  (r.get("name") or "")[:70]))
    if not csvs:
        raise SystemExit("ERROR: el dataset objetivo no tiene recursos CSV.")
    urls = [r["url"] for r in csvs]
    tiempos["seleccion_s"] = round(time.time() - t0, 3)

    # ---------------- ETAPA 3: extracción ----------------------------------- #
    t0 = time.time()
    log("\n[3/4] EXTRACCIÓN (HTTP + parseo en memoria, en %d tareas)" % len(urls))
    rdd_filas = (
        sc.parallelize(urls, len(urls))
        .flatMap(descargar_y_parsear)
        .map(_a_tupla)
    )
    df = spark.createDataFrame(rdd_filas, schema=ESQUEMA).cache()
    filas_extraidas = df.count()
    t_extraccion = time.time() - t0
    log("  filas extraídas y parseadas: %d  [%.1f s]" % (filas_extraidas, t_extraccion))
    if filas_extraidas == 0:
        raise SystemExit("ERROR: no se extrajo ninguna fila.")
    tiempos["extraccion_s"] = round(t_extraccion, 3)

    # ---------------- ETAPA 4: landing Parquet ------------------------------ #
    t0 = time.time()
    log("\n[4/4] LANDING Parquet en HDFS (%s, particionado por %s)"
        % (args.salida, COL_PARTICION))
    (df.repartition(4, F.col(COL_PARTICION))
       .write.mode("overwrite")
       .option("compression", "snappy")
       .partitionBy(COL_PARTICION)
       .parquet(args.salida))
    t_escritura = time.time() - t0
    tiempos["escritura_parquet_s"] = round(t_escritura, 3)

    t0 = time.time()
    df_hdfs = spark.read.parquet(args.salida)
    filas_hdfs = df_hdfs.count()
    tiempos["verificacion_lectura_s"] = round(time.time() - t0, 3)
    n_particiones = df_hdfs.select(COL_PARTICION).distinct().count()
    log("  escrito y releído: %d filas en %d particiones %s  [escritura %.1f s]"
        % (filas_hdfs, n_particiones, COL_PARTICION, t_escritura))
    log("  esquema en Parquet:")
    for campo in df_hdfs.schema:
        log("    %-28s %s" % (campo.name, campo.dataType.simpleString()))
    conteo_particiones = {
        r[COL_PARTICION]: r["n"] for r in
        df_hdfs.groupBy(COL_PARTICION).agg(
            F.count("*").alias("n")).orderBy(COL_PARTICION).collect()
    }

    # Control de alineación por NOMBRE de columna: los 2 CSV no traen ni el mismo
    # orden ni el mismo nº de columnas (el 2.º añade DIFERIMIENTO_1 tras
    # FEC_RESULTADO_1 y DIFERIMIENTO_2 al final). Por eso cada archivo se parsea
    # con SU cabecera y se mapea por nombre; si se leyera el directorio con
    # read.csv + mergeSchema, Spark mezclaría por posición y PROCEDIMIENTO_1
    # quedaría corrido en las 23.812 filas del 2.º archivo.
    creat = df_hdfs.select(
        F.sum(F.when(F.upper(F.col("PROCEDIMIENTO_1")).like("%CREATININA%"), 1).otherwise(0)).alias("creat_1"),
        F.sum(F.when(F.upper(F.col("PROCEDIMIENTO_2")).like("%CREATININA%"), 1).otherwise(0)).alias("creat_2"),
        F.sum(F.when(F.upper(F.col("PROCEDIMIENTO_1")).like("%GLUCOSA%"), 1).otherwise(0)).alias("gluc_1"),
        F.sum(F.when(F.upper(F.col("PROCEDIMIENTO_2")).like("%GLUCOSA%"), 1).otherwise(0)).alias("gluc_2"),
        F.count("*").alias("total"),
    ).collect()[0].asDict()
    creat = {k: int(v or 0) for k, v in creat.items()}
    log("  control de alineación (creatinina/glucosa en PROCEDIMIENTO_1 vs _2):")
    log("    creatinina en col 1: %d | en col 2: %d | suma: %d | total filas: %d"
        % (creat["creat_1"], creat["creat_2"],
           creat["creat_1"] + creat["creat_2"], creat["total"]))
    log("    glucosa    en col 1: %d | en col 2: %d | suma: %d"
        % (creat["gluc_1"], creat["gluc_2"], creat["gluc_1"] + creat["gluc_2"]))

    # nulos por columna sobre lo extraído (evidencia de calidad, no se filtra nada)
    nulos = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in COLS]).collect()[0]
    nulos = {c: int(nulos[c] or 0) for c in COLS}

    # ---------------- linaje ------------------------------------------------ #
    stats = sorted(ESTADISTICAS.value, key=lambda d: d["archivo"])
    filas_csv = sum(s["filas"] for s in stats)
    linaje = {
        "proceso": "scraping PNDA -> Parquet HDFS (spark)",
        "script": os.path.abspath(__file__),
        "fecha_ejecucion": marca.isoformat(timespec="seconds"),
        "duracion_total_s": round(time.time() - inicio, 3),
        "tiempos_por_etapa_s": tiempos,
        "spark": {"version": spark.version, "master": sc.master,
                  "app_id": sc.applicationId,
                  "python_driver": sys.version.split()[0],
                  "python_ejecutores": os.environ.get("PYSPARK_PYTHON"),
                  "particiones_catalogo": particiones,
                  "hilos_por_particion": int(os.environ.get("PNDA_HILOS_PARTICION", "4"))},
        "descubrimiento": {
            "endpoint_lista": catalogo_url,
            "http_status": respuesta["status"],
            "datasets_en_portal": len(slugs),
            "palabras_clave": len(KEYWORDS_SALUD),
            "slugs_candidatos": len(candidatos),
            "package_show_consultados": total_catalogo,
            "package_show_fallidos": con_error,
            "datasets_salud_con_csv": n_salud,
            "bytes_package_list": respuesta["bytes"],
        },
        "seleccion": {
            "criterio": "id CKAN == %s dentro del catálogo de salud" % ID_OBJETIVO,
            "id": elegido["id"],
            "slug": elegido["slug"],
            "titulo": elegido["titulo"],
            "organizacion": elegido["organizacion"],
            "licencia": elegido["licencia"],
            "publicado": elegido["publicado"],
            "url_dataset": elegido["url_dataset"],
            "endpoint_detalle": url_pkg,
            "recursos_totales": len(recursos),
            "recursos_seleccionados": len(csvs),
            "recursos_descartados": [
                {"name": r.get("name"), "format": r.get("format")}
                for r in recursos if not _es_recurso_csv(r)
            ],
        },
        "extraccion": {
            "metodo": "urllib.request en mapPartitions/flatMap de Spark (paralelo por recurso)",
            "archivos": stats,
            "bytes_totales": sum(s["bytes"] for s in stats),
            "filas_por_csv": filas_csv,
            "filas_extraidas": filas_extraidas,
            "columnas_esquema": len(COLS),
            "nulos_por_columna": nulos,
        },
        "landing": {
            "ruta_hdfs": args.salida,
            "formato": "parquet",
            "compresion": "snappy",
            "particionado_por": COL_PARTICION,
            "filas_en_hdfs": filas_hdfs,
            "n_particiones": n_particiones,
            "filas_por_particion": conteo_particiones,
            "esquema": [{"columna": c.name, "tipo": c.dataType.simpleString()}
                        for c in df_hdfs.schema],
            "control_columnas": creat,
        },
    }
    linaje["cuadre"] = {
        "filas_csv_descargados": filas_csv,
        "filas_parquet": filas_hdfs,
        "diferencia": filas_hdfs - filas_csv,
    }

    ruta_linaje = args.linaje or os.path.join(
        DIR_SCRIPT, "linaje_%s.json" % marca.strftime("%Y%m%dT%H%M%S"))
    with open(ruta_linaje, "w", encoding="utf-8") as fh:
        json.dump(linaje, fh, ensure_ascii=False, indent=1)

    log("\n" + "=" * 78)
    log("RESUMEN")
    for s in stats:
        log("  %-58s %7.2f MB %8d filas  sha256=%s…"
            % (s["archivo"][:58], s["mb"], s["filas"], s["sha256"][:16]))
    log("  filas por CSV: %d | filas en Parquet: %d | diferencia: %d"
        % (filas_csv, filas_hdfs, filas_hdfs - filas_csv))
    log("  particiones %s: %d  (de %s a %s)"
        % (COL_PARTICION, n_particiones, min(conteo_particiones),
           max(conteo_particiones)))
    log("  tiempos: %s" % json.dumps(tiempos, ensure_ascii=False))
    log("  total: %.1f s" % (time.time() - inicio))
    log("  linaje: %s" % ruta_linaje)
    log("SCRAPING PNDA OK")
    log("=" * 78)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
