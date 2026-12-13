#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
verificar_parquet.py — verificación independiente del landing del scraping.

Lee el Parquet que dejó `scraping_pnda.py` en HDFS y comprueba:
  * conteo de filas y nº de particiones `anio_mes`
  * esquema inferido y rango de fechas
  * alineación por nombre de columna: SUM(CASE WHEN PROCEDIMIENTO_i LIKE '%CREATININA%')
    en columna 1 y en columna 2 (la suma debe dar el total de filas)

Uso:
  bash cluster/bin/cluster.sh nodo master spark-submit --master spark://master:7077 \
      --executor-memory 1g --total-executor-cores 4 \
      --conf spark.pyspark.python=/home/arbues/.local/share/uv/python/cpython-3.11-linux-x86_64-gnu/bin/python3.11 \
      /home/arbues/macrodatos/exam_final/code/scraping/verificar_parquet.py
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RUTA = sys.argv[1] if len(sys.argv) > 1 else "hdfs://master:9000/parquet/pnda_erc"

spark = (SparkSession.builder.appName("verificar-pnda-erc")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

print("=" * 78, flush=True)
print("VERIFICACIÓN DEL LANDING  %s" % RUTA, flush=True)
print("Spark %s | master %s" % (spark.version, spark.sparkContext.master), flush=True)
print("=" * 78, flush=True)

df = spark.read.parquet(RUTA)

print("\n--- 1. conteo de filas -------------------------------------------------", flush=True)
print("count() = %d" % df.count(), flush=True)

print("\n--- 2. particiones -----------------------------------------------------", flush=True)
part = (df.groupBy("anio_mes").agg(F.count("*").alias("filas"))
        .orderBy("anio_mes").collect())
print("particiones anio_mes: %d (de %s a %s)" % (len(part), part[0]["anio_mes"],
                                                part[-1]["anio_mes"]), flush=True)
print("suma de filas por partición: %d" % sum(p["filas"] for p in part), flush=True)
print("primeras 12:", flush=True)
for p in part[:12]:
    print("   %s  %6d" % (p["anio_mes"], p["filas"]), flush=True)
print("últimas 3:", flush=True)
for p in part[-3:]:
    print("   %s  %6d" % (p["anio_mes"], p["filas"]), flush=True)

print("\n--- 3. esquema inferido ------------------------------------------------", flush=True)
df.printSchema()

print("\n--- 4. columnas y tipos (nombres) --------------------------------------", flush=True)
for c in df.schema:
    print("   %-26s %s" % (c.name, c.dataType.simpleString()), flush=True)

print("\n--- 5. rango temporal y diagnóstico ------------------------------------", flush=True)
df.select(F.min("FECHA_MUESTRA").alias("min"), F.max("FECHA_MUESTRA").alias("max"),
          F.countDistinct("FECHA_MUESTRA").alias("fechas"),
          F.countDistinct("ID_PACIENTE").alias("pacientes"),
          F.countDistinct("COD_DIAG").alias("dx")).show(truncate=False)

print("\n--- 6. control de alineación por nombre de columna ----------------------", flush=True)
creat = df.select(
    F.sum(F.when(F.upper("PROCEDIMIENTO_1").like("%CREATININA%"), 1).otherwise(0)).alias("creat_col1"),
    F.sum(F.when(F.upper("PROCEDIMIENTO_2").like("%CREATININA%"), 1).otherwise(0)).alias("creat_col2"),
    F.sum(F.when(F.upper("PROCEDIMIENTO_1").like("%GLUCOSA%"), 1).otherwise(0)).alias("gluc_col1"),
    F.sum(F.when(F.upper("PROCEDIMIENTO_2").like("%GLUCOSA%"), 1).otherwise(0)).alias("gluc_col2"),
    F.count("*").alias("total"),
).collect()[0].asDict()
creat = {k: int(v or 0) for k, v in creat.items()}
print("creatinina en PROCEDIMIENTO_1 : %d" % creat["creat_col1"], flush=True)
print("creatinina en PROCEDIMIENTO_2 : %d" % creat["creat_col2"], flush=True)
print("suma creatinina 1+2           : %d   (total filas %d) -> %s"
      % (creat["creat_col1"] + creat["creat_col2"], creat["total"],
         "OK" if creat["creat_col1"] + creat["creat_col2"] == creat["total"] else "FALLA"),
      flush=True)
print("glucosa    en PROCEDIMIENTO_1 : %d" % creat["gluc_col1"], flush=True)
print("glucosa    en PROCEDIMIENTO_2 : %d" % creat["gluc_col2"], flush=True)

print("\n--- 7. conteo por archivo de origen ------------------------------------", flush=True)
df.groupBy("archivo_origen").agg(F.count("*").alias("filas"),
                                 F.min("FECHA_MUESTRA").alias("desde"),
                                 F.max("FECHA_MUESTRA").alias("hasta")).show(truncate=False)

print("\n--- 8. DIFERIMIENTO_1/2 (solo existe en el 2.º CSV) --------------------", flush=True)
df.select(F.sum(F.col("DIFERIMIENTO_1").isNotNull().cast("int")).alias("no_nulos_diferimiento_1"),
          F.sum(F.col("DIFERIMIENTO_2").isNotNull().cast("int")).alias("no_nulos_diferimiento_2"),
          F.count("*").alias("total")).show(truncate=False)

print("\n--- 9. SQL equivalente (como se pedirá en el informe) ------------------", flush=True)
SQL = (
    "SELECT SUM(CASE WHEN upper(PROCEDIMIENTO_1) LIKE '%CREATININA%' THEN 1 ELSE 0 END) AS creat_1, "
    "SUM(CASE WHEN upper(PROCEDIMIENTO_2) LIKE '%CREATININA%' THEN 1 ELSE 0 END) AS creat_2, "
    "COUNT(*) AS total FROM parquet.`" + RUTA + "`"
)
print(SQL, flush=True)
spark.sql(SQL).show(truncate=False)

print("VERIFICACIÓN OK", flush=True)
spark.stop()
