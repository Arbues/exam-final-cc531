# ESTADO — Examen Final CC531 (16-dic-2026)

Enunciado: `material/Finalcc531_262.pdf` · Entrega **16-dic-2026 20:00** · Exposición 12 min.
Integrantes: Pezo Sergio · Pérez Arbués.

## Semáforo

```
enunciado + guía del clúster + plantillas del profesor ......... OK  material/
dataset de SALUD elegido, descargado y perfilado ............... OK  docs/01-dataset.md
clúster 3 nodos: HDFS (2 DataNodes) + Spark (master + 2 workers) OK  cluster.sh status
Hive Metastore (Hive 3.1.3 + PostgreSQL 5433, thrift 9083) ..... OK  docs/03-hive-metastore.md
base de datos lógica salud_erc + modelo dimensional en HDFS .... OK  code/elt/10_elt_erc.sql
ml_dataset (filas útiles para ML) ............................. OK  134 606 filas
Q1 MLP regresión (clúster) .................................... OK  RMSE 3,251 · R² 0,221
Q2 SVR regresión (clúster) .................................... OK  RMSE 3,211 · R² -0,067
Q3 Random Forest clasificación (clúster) ....................... OK  Acc 0,6737 · F1 0,6609
Q4 KNN clasificación (clúster) ................................ OK  Acc 0,4590 · F1 0,4074
web scraping con Spark -> Parquet en HDFS ..................... OK  /parquet/pnda_erc · 139 161 filas
nodo único: Hive Metastore propio + ELT + 4 modelos ........... OK  9084 · 134 606 filas · speedup 0,95-1,04
informe LaTeX + presentación Beamer .......................... OK  31 páginas · 26 láminas · 0 marcadores
gráficas de pérdida, monitores y comparativas ................ OK  17 PNG en evidencias/graficos
14 capturas de pantalla del informe .......................... OK  evidencias/capturas
repo GitHub con Sergio como colaborador ...................... OK  thsergitox con permiso write
registro del dataset en la hoja del aula ..................... pendiente (requiere navegador con el usuario)
guía de demo en vivo para la exposición ...................... OK  presentacion/DEMO.md
presentación rehecha (método LC3) + guion literal .............. OK  presentacion/guion-exposicion.md
KNN nodo único: JSON viejo reemplazado por la corrida real ..... OK  Acc 0,4590 · 60,42 s · speedup 0,98
informe: cifras del KNN corregidas y recompilado ............... OK  31 páginas
demo ensayada de punta a punta (16-dic) ....................... OK  up all -> 11 daemons UP · catálogos 134606 · C1 cluster y nodo1 OK
```

## Arquitectura implementada

```
master  127.0.1.11   NameNode + SecondaryNameNode + Spark Master + Hive Metastore
slave1  127.0.1.12   DataNode (9866) + Spark Worker (4 cores / 2 g)
slave2  127.0.1.13   DataNode (9886) + Spark Worker (4 cores / 2 g)
nodo1   127.0.2.11   NameNode + DataNode + Spark Master/Worker (8 cores / 4 g)
```

Sin Docker ni VirtualBox disponibles y sin privilegios de root, los nodos son
máquinas virtuales ligeras: cada daemon corre en su propio namespace de UTS
(hostname propio) y de montaje con su `/etc/hosts`, sobre loopback 127.0.1.x y
con directorios de datos, configuración, PID y logs independientes.
Versiones de la guía del curso: Hadoop 3.3.6 y Spark 3.5.8, Java 11.

## Cifras verificadas

- HDFS: 2 DataNodes vivos, `dfs.replication=2`; `fsck` del archivo de prueba con
  `Live_repl=2` en 127.0.0.1:9866 y 127.0.0.1:9886, HEALTHY.
- ELT: 139 161 filas de staging → 139 161 limpias → 134 606 en `ml_dataset`
  (se descartan lecturas imposibles y diagnósticos fuera de N18.x).
- Distribución de clases del objetivo `estadio`: Estadio 3 39 281 · No especificada
  33 860 · Estadio 5-6 33 734 · Leve 1-2 13 983 · Estadio 4 13 748.
- 65 612 pacientes y 236 establecimientos distintos.
- Q1 MLP (9-16-1, 60 épocas): RMSE 3,2510 · MSE 10,5689 · MAE 2,3812 · R² 0,2214.
- Q2 SVR (ε-insensible, 40 épocas): RMSE 3,2105 · MSE 10,3073 · MAE 1,2598 · R² -0,0671.

## Decisiones tomadas y por qué

- **Nodos como VMs ligeras, no contenedores**: la máquina no tiene Docker Desktop,
  VirtualBox ni sudo; los namespaces de Linux dan aislamiento real de hostname,
  `/etc/hosts` y directorios, y permiten el despliegue que pide el enunciado.
- **Spark standalone** (no YARN): el enunciado describe el Master de Spark en el
  maestro y Workers en los esclavos.
- **MLP y SVR implementados sobre RDDs**: Spark 3.5.8 no trae
  `MultilayerPerceptronRegressor` ni `LinearSVR` en su API; se programó el
  descenso de gradiente/subgradiente distribuido, que además produce la curva de
  pérdida de entrenamiento exigida.
- **KNN sobre Spark SQL**: MLlib no incluye KNN; se resuelve con producto
  cartesiano, distancia euclidiana estandarizada, ventana por rango y voto.
- **Consultas con objetivos distintos** para no duplicar preguntas: creatinina
  (Q1), días de demora del laboratorio (Q2), estadio ERC (Q3), categoría de
  glucemia derivada (Q4).
- **Extracción de exámenes por nombre del procedimiento**: en el dataset la
  pareja (PROCEDIMIENTO_i, RESULTADO_i) no está ordenada de forma fija.
- **Alias `master` dentro de nodo1**: los `.scala` escriben el JSON de resultados en
  `hdfs://master:9000/resultados/ml/`; en `nodo_unico/etc/hosts` `master` resuelve a
  `127.0.2.11` (generado por `cluster/bin/generar-conf.sh`), así que en el nodo único
  cae en su HDFS propio sin tocar los `.scala` (ver `docs/04-nodo-unico.md` §3.3).

## Qué falta

Solo el registro del dataset en la hoja del aula (externo, requiere navegador con el
usuario). El resto está cerrado; el detalle de los datos no medidos y la verificación
de las compilaciones está en `docs/90-pendientes-informe.md`.
