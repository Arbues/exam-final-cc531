# Examen Final CC531 — Análisis en Macrodatos (UNI, 2026-2)

Clúster de Spark sobre HDFS multinodo, Hive Metastore, web scraping de la PNDA,
flujo ELT con Spark SQL y cuatro consultas de Machine Learning comparadas entre
clúster y nodo único.

**Integrantes:** Pezo Sergio · Pérez Arbués
**Entrega:** 16-dic-2026 · **Exposición:** 12 minutos

## Dataset

Exámenes de Laboratorio de Consulta Externa de Pacientes Diagnosticados con
Patologías Relacionadas a Enfermedad Renal — EsSalud, publicado en la
Plataforma Nacional de Datos Abiertos del Perú (PNDA).
Ver `docs/01-dataset.md`.

## Mapa del repositorio

```
material/                 enunciado del examen, guía del clúster Spark, plantillas oficiales
docs/                     análisis del dataset, Hive Metastore, scraping, nodo único, teoría, pendientes
data/raw/                 CSV originales descargados de la PNDA + metadatos
code/scraping/            extracción automatizada desde la PNDA hacia Parquet en HDFS
code/elt/                 script Spark SQL (creación, carga y transformación) + runner
code/ml/                  las 4 consultas de ML en .scala + runner cluster/nodo único
code/monitor_recursos.py  muestreo de CPU por núcleo y memoria durante las corridas
cluster/                  configuración y scripts del clúster de 3 nodos
nodo_unico/               configuración del nodo único de comparación
resultados/               métricas en JSON/CSV, monitores y tablas del informe
evidencias/salidas/       salida real de cada ejecución (obligatorio del enunciado)
informe/                  informe LaTeX y PDF
presentacion/             diapositivas Beamer
```

## Cómo reproducir

```bash
# 1. clúster de 3 nodos (master + slave1 + slave2)
bash cluster/bin/generar-conf.sh
bash cluster/bin/cluster.sh format cluster
bash cluster/bin/cluster.sh up cluster
bash cluster/bin/cluster.sh status

# 2. Hive Metastore (PostgreSQL en modo usuario + thrift 9083)
bash hive/bin/hms.sh start

# 3. extracción automatizada desde la PNDA -> Parquet en HDFS
bash cluster/bin/cluster.sh nodo master spark-submit --master spark://master:7077 \
  --executor-memory 1g --total-executor-cores 4 code/scraping/scraping_pnda.py

# 4. ELT: base de datos lógica + modelo dimensional + tabla de ML
bash code/elt/run_elt.sh

# 5. consultas de ML en el clúster y en el nodo único
bash code/ml/run_modelo.sh 10_mlp_regresion.scala cluster
bash code/ml/run_modelo.sh 20_svm_regresion.scala cluster
bash code/ml/run_modelo.sh 30_rf_clasificacion.scala cluster
bash code/ml/run_modelo.sh 40_knn_clasificacion.scala cluster
bash cluster/bin/cluster.sh up nodo1
bash code/ml/run_modelo.sh 10_mlp_regresion.scala nodo1   # idem para el resto

# 6. tablas y gráficas (bin/graficos.sh usa uv sin tocar el python del sistema)
python3 code/tablas_metricas.py
bash bin/graficos.sh
```

El detalle de estado, cifras y decisiones está en `ESTADO.md`.
