# Examen Final CC531 — Parte 1: 6 preguntas de teoría

Curso: Análisis en Macrodatos (CC531 A, 2026-2), prof. Eduardo Yauri Lozano.
Formato de la Parte 1 [6 pts]: «Resolver en el laboratorio de clase 6 preguntas de teoría de forma
individual, en hoja y con lapicero» (`material/Finalcc531_262.txt`, Parte 1). El parcial usó el mismo
formato y aclaró «abarca todos los temas hasta el parcial»; el final **no** acota, así que la selección
cubre las 15 semanas.

Cada pregunta trae: (a) enunciado probable, (b) respuesta de 6–12 líneas para copiar a mano,
(c) los datos exactos que el profesor busca, (d) archivo y página del curso. Todo lo que no está en el
material va marcado **(completar con conocimiento general)**.

## Selección y cobertura

| # | Tema | Semanas (sílabo) | Por qué entra |
|---|---|---|---|
| Q1 | HDFS / GFS: bloques, réplicas, daemons | 1–3 | Base del clúster; la guía del profe fija puertos y servicios |
| Q2 | MapReduce: fases, shuffle, combiner; vs Spark | 2–3, 10 | Ya preguntó «memoria Hadoop vs Spark» por escrito (PC3) |
| Q3 | Data Warehouse vs Data Lake vs Lakehouse; ETL/ELT | 5–7 | Tema central de la PC2 y del ELT que exige la Parte 2 |
| Q4 | OLAP: cubo, hechos/dimensiones, esquemas, operaciones | 6 | Semana propia del sílabo; vocabulario que el profe usa en clase |
| Q5 | RDD vs DataFrame: linaje, lazy, narrow/wide, Catalyst | 9–11 | Ya cayó «linaje de RDD» en la PC3; sostiene toda la Parte 2 |
| Q6 | Clúster Spark: driver/executors, DAG→stages, shuffle, speedup | 12, 15 | La Parte 2 pide speedup, CPU y memoria en clúster vs 1 nodo |

Reserva (ver «Preguntas de reserva»): `spark.ml`/métricas, Spark Streaming, Hive Metastore/Parquet, BI/datamart.

---

## Q1 — HDFS (arquitectura heredada de GFS)

**(a) Pregunta.** Describa la arquitectura de HDFS: qué guarda el NameNode y qué los DataNode, cómo se
almacena un archivo en bloques y réplicas, cómo se tolera la caída de un nodo y qué servicio corre en
cada máquina de un clúster de 3 nodos (con sus puertos).

**(b) Respuesta modelo.**

> HDFS es un sistema de archivos distribuido maestro-esclavo. El NameNode guarda **en memoria** el namespace y los metadatos (mapeo archivo→bloque y ubicación de cada réplica) y nunca transporta los datos; los DataNode almacenan los bloques, verifican su checksum y le reportan periódicamente.
>
> Un archivo se corta en bloques: GFS usa chunks de **64 MB** con id de 64 bits y **3 réplicas** por defecto; en HDFS 3 el bloque por defecto es de 128 MB (completar con conocimiento general).
>
> El cliente pide al NameNode el bloque y sus ubicaciones, las cachea y luego lee o escribe **directo en el DataNode**, así el NameNode no se convierte en cuello de botella.
>
> Si un DataNode cae, el NameNode re-replica los bloques cuya cuenta baja del umbral (3) y el trabajo se re-ejecuta en otro nodo: el dato sobrevive sin RAID.
>
> El **SecondaryNameNode no es réplica**: toma instantáneas (checkpoints) de las estructuras en memoria del NameNode para evitar la corrupción del sistema de archivos y acelerar su recuperación.
>
> En el clúster del curso: master → NameNode (UI 9870), SecondaryNameNode y ResourceManager (8088); esclavos → DataNode (9864) y NodeManager (8042); `fs.defaultFS=hdfs://master:9000`, `dfs.replication=2`.

**(c) Datos que el profesor espera ver.**

- `NameNode`, `DataNode`, `SecondaryNameNode`, `ResourceManager`, `NodeManager` (los 5 de `jps`).
- 64 MB / 3 réplicas (GFS) · 128 MB (HDFS 3, valor por defecto).
- `hdfs://master:9000` · `dfs.replication=2`.
- Puertos: 9870 (NameNode), 8088 (ResourceManager), 9864 (DataNode), 8042 (NodeManager).
- Metadatos en memoria ≈ 64 bytes por chunk; operación de escritura con *lease* de 60 s.

**(d) Fuente.** `material/teoria/07 GFS01_v03.pdf` p. 6–7, 9–16, 28, 32–34 ·
`material/teoria/01 Hadoop A_v12.pdf` p. 23, 26, 29, 31 ·
`material/teoria/Instalacion_y_Configuracion_de_Hadoop_3_en_cluster_de_nodos.pdf` p. 1, 2, 5.

---

## Q2 — MapReduce: fases y por qué Spark es más rápido

**(a) Pregunta.** Explique el modelo MapReduce con el ejemplo WordCount (map, shuffle, reduce, combiner)
y justifique por qué Spark obtiene mejores tiempos que Hadoop MapReduce.

**(b) Respuesta modelo.**

> MapReduce exige dos funciones: `map(k1,v1) → lista(k2,v2)` y `reduce(k2, lista(v2)) → lista(v3)`; el map emite pares intermedios y el reduce los agrupa por clave.
>
> La ejecución parte el input en **M piezas de 16 a 64 MB**; el master asigna M tareas map y R tareas reduce. El map escribe los pares intermedios en un **buffer de memoria** y los derrama a disco local particionados en R regiones con `hash(key) mod R`; el reduce los lee por red, los **ordena por clave** y aplica `reduce`; la salida va a `part-r-00000`.
>
> El **combiner** es un mini-reduce que corre en el nodo del map y agrega parcialmente antes de cruzar la red (mismo código que el reduce): evita mandar `(the,1)` mil veces.
>
> En WordCount: `map` emite `(palabra,1)`; el shuffle agrupa `(fox,[1,1,1])`; el reduce emite `fox 3`.
>
> Tolerancia: si un worker cae, las tareas map completadas se re-ejecutan (su salida era disco local) y las reduce no; el master lanza *backup tasks* para los nodos rezagados.
>
> Spark gana porque MapReduce **lee y escribe disco en cada fase** y replica los intermedios 3 veces; Spark guarda los RDD intermedios **en memoria** (10–100× más rápido que red/disco), tolera fallos por re-ejecución del linaje en lugar de replicación, y el WordCount cabe en 5 líneas: `textFile → flatMap → map((_,1)) → reduceByKey(_+_) → collect()`.

**(c) Datos que el profesor espera ver.**

- M piezas de **16–64 MB** · R regiones · `hash(key) mod R`.
- `combiner` = agregación parcial en el nodo map, mismo código que el reduce; en Spark lo hace `reduceByKey`.
- «Todo se lee y se escribe en disco» + 3 réplicas (Hadoop) vs «datos en memoria» (Spark) = **10–100×**.
- Tolerancia: map se re-ejecuta, reduce no; backup tasks.
- WordCount en 5 transformaciones/acciones.

**(d) Fuente.** `material/teoria/02 MapReduce_v22.pdf` p. 2–3, 10–18 ·
`material/teoria/02 BigDataWordCount.pdf` p. 20, 24–25 ·
`material/teoria/09 SparkMapReduce_es.pdf` p. 3–4, 9, 14, 49–53 ·
`material/teoria/09 RDD_v02.pdf` p. 22.

---

## Q3 — Data Warehouse vs Data Lake vs Lakehouse (y ETL vs ELT)

**(a) Pregunta.** Compare Data Warehouse, Data Lake y Lakehouse en esquema, formatos, ACID, tipos de
datos y costo. Indique qué es el ELT y en qué se diferencia del ETL.

**(b) Respuesta modelo.**

> **Data Warehouse**: repositorio centralizado y única fuente de verdad, estructurado, **schema-on-write** (el dato se valida al entrar), optimizado para SQL, con ACID y viaje en el tiempo. Límites: solo datos estructurados, esquema rígido, costo alto al escalar y *lock-in* del motor; no soporta texto, audio, vídeo ni ML.
>
> **Data Lake**: guarda todo tipo de datos en almacenamiento de objetos barato, con **schema-on-read** y formatos abiertos (CSV, JSON, Parquet). Límites: no es ACID, no está optimizado para SQL, modificaciones complejas → «pantano de datos» y BI pobre.
>
> **Lakehouse**: data lake + **capa de metadatos transaccional** (Delta Lake de Databricks 2016, Hudi en Uber, Iceberg en Netflix), que aporta ACID con snapshots, viaje en el tiempo, *data skipping*, evolución de esquema y esquema híbrido sobre Parquet.
>
> Arquitectura en 4 capas: almacenamiento de objetos (RAW) → logs ACID/manifiestos → motores de consulta (Spark, Trino) → presentación (Power BI, Tableau).
>
> **ETL**: extraer del OLTP, transformar en tablas temporales y cargar al DW (inicial, incremental, total). **ELT**: se carga el crudo al lake en Parquet y se transforma **dentro del motor** con SQL; es lo que hace el examen: Spark SQL crea la base lógica sobre HDFS y de ahí salen los datos para el análisis y el ML.

**(c) Datos que el profesor espera ver.**

- `schema-on-write` (DW) vs `schema-on-read` (lake) vs `schema híbrido` (lakehouse).
- ACID + *time travel* + capa de metadatos; Parquet/ORC como formato abierto.
- Delta Lake (Databricks, 2016), Apache Hudi (Uber), Apache Iceberg (Netflix).
- 4 características del DW: orientado a sujetos, integrado, **no volátil**, variante en el tiempo.
- ETL = transformar antes de cargar; ELT = cargar crudo y transformar con SQL en el motor.

**(d) Fuente.** `material/teoria/Data Lakehouse.pdf` p. 3–11, 16–17 ·
`material/teoria/04 LakeVsLakeHouse_v03ppt.pdf` p. 2–3, 10 ·
`material/teoria/Data warehouse HB 261.pdf` p. 3, 7, 8 ·
`material/teoria/Lakehouse Andy Aguilar.pdf` p. 2–4.
El material **nombra** ELT pero no lo define (`Lakehouse Andy Aguilar.pdf` p. 2); la definición de ELT
va como conocimiento general.

---

## Q4 — OLAP: cubo, hechos y dimensiones, operaciones

**(a) Pregunta.** ¿Qué es un cubo OLAP? Defina tabla de hechos, dimensión, medida, jerarquía y
granularidad; describa las operaciones de consulta y los esquemas estrella y copo de nieve.

**(b) Respuesta modelo.**

> Un cubo OLAP (hipercubo) convierte datos planos en una **matriz de N dimensiones**: cada eje es una dimensión y la intersección de los ejes da el valor del indicador (ventas de teléfonos Standard en 1997 en la región Vaud).
>
> La **tabla de hechos** tiene PK compuesta por las claves de las dimensiones más las **medidas** numéricas (importe, cantidad) y es la que crece más rápido. Las **dimensiones** son los atributos descriptivos (tiempo, producto, cliente, región) que sirven para filtrar y agrupar: tablas anchas, pocas filas, PK y claves foráneas.
>
> Las medidas son numéricas y cruzan todas las dimensiones: **naturales** (suma, cuenta, mínimo, máximo, cuenta de distintos) y **calculadas** (importe = precio × cantidad).
>
> **Jerarquía**: relación 1-n padre-hijo de dos o más niveles (Año→Trimestre→Mes). **Granularidad**: nivel de detalle; lo fino se resume, lo resumido no se desagrega.
>
> Operaciones: **drill-down** (más detalle), **drill-up/roll-up** (resumen), **drill-across** (un criterio más), **roll-across**, **pivot** (intercambia filas y columnas) y **page** (secciona el cubo). Se consulta con MDX.
>
> **Estrella**: hechos al centro y dimensiones desnormalizadas alrededor; **copo de nieve**: dimensiones normalizadas en subdimensiones; **constelación**: varios hechos comparten dimensiones.
>
> OLTP vs OLAP: operacional vs decisión, actual vs actual+histórico, normalizado vs multidimensional.

**(c) Datos que el profesor espera ver.**

- Hechos (PK compuesta + medidas) / dimensiones / medidas naturales y calculadas.
- `drill-down`, `drill-up (roll-up)`, `drill-across`, `pivot`, `page` · `MDX`.
- Esquema **estrella**, **copo de nieve**, **constelación** (starflake).
- Granularidad: «a mayor detalle, mayor posibilidad analítica; solo se resume, no al revés».
- Tabla OLTP vs OLAP: operacional/decisión · actual/actual+histórico · normalizada/multidimensional.

**(d) Fuente.** `material/teoria/05 B_OLAP.pdf` p. 15–34 (cubo p. 26–28; jerarquías p. 30;
granularidad p. 31; operaciones p. 32–40) · `material/teoria/05 C_BI_v11.pdf` p. 14 ·
`material/teoria/Data warehouse HB 261.pdf` p. 8.

---

## Q5 — RDD vs DataFrame: linaje, pereza, narrow/wide, Catalyst

**(a) Pregunta.** Compare RDD y DataFrame en Spark (estructura, optimización y tolerancia a fallos).
Explique linaje, evaluación perezosa y dependencias narrow/wide, con un ejemplo de WordCount.

**(b) Respuesta modelo.**

> Un **RDD** es una colección de registros particionada, **inmutable y read-only**, tipada (`RDD[String]`), creada con transformaciones deterministas. Su tolerancia a fallos es el **linaje**: se guarda el grafo de transformaciones, no los datos, y una partición perdida se recalcula; no hay replicación.
>
> Es **perezoso**: `map`, `filter`, `flatMap`, `reduceByKey` solo construyen el plan y la ejecución arranca con una **acción** (`count`, `collect`, `take`, `saveAsTextFile`). `persist()`/`cache()` guardan particiones en RAM y las derraman a disco si no caben.
>
> **Narrow** (`map`, `filter`: una partición padre → una hija) permite *pipeline* dentro de un stage; **wide** (`groupByKey`, `reduceByKey`, `join`: varias padres → una hija) obliga a **shuffle** y corta el plan en stages; cada stage corre una task por partición.
>
> Un **DataFrame** es una colección distribuida de filas **con esquema** (en Scala, `DataFrame = Dataset[Row]`): el RDD sufre borrado de tipos y Spark no ve su estructura; el DataFrame sí, y sus operadores construyen un AST que **Catalyst** reordena y poda antes de generar código.
>
> Práctica: RDD para datos no estructurados o partición fina; DataFrame para SQL, ETL y ML. WordCount: `textFile → flatMap(_.split("\t")) → map((_,1)) → reduceByKey(_+_)`: las tres primeras son narrow y `reduceByKey` es el shuffle.

**(c) Datos que el profesor espera ver.**

- Inmutable / read-only · perezoso · `persist` con derrame a disco · LRU.
- Linaje (lineage) = grafo de transformaciones; tolerancia por reejecución.
- `narrow` vs `wide` → shuffle; DAG → stages → una task por partición.
- `DataFrame = Dataset[Row]`; esquema (nombre y tipo de columna); optimizador **Catalyst**.
- Transformación vs acción con dos ejemplos de cada una.

**(d) Fuente.** `material/teoria/09 RDD_v02.pdf` p. 3–6, 22, 27, 30, 32–34 ·
`material/teoria/09 SparkMapReduce_es.pdf` p. 17, 19–20, 48, 54 ·
`material/teoria/09 SparkSqlDataframees.pdf` p. 2, 11, 13–15, 17, 21.

---

## Q6 — Clúster Spark: ejecución de un job y medida del rendimiento

**(a) Pregunta.** Describa cómo ejecuta Spark un job en un clúster (driver, SparkContext, cluster
manager, executors) y cómo se mide el rendimiento con speedup, eficiencia y scaleout. ¿Por qué el
speedup no es lineal?

**(b) Respuesta modelo.**

> El **driver** crea el `SparkContext`, que indica a Spark cómo y dónde acceder al clúster; el **cluster manager** (YARN en el curso, o el standalone de Spark) reparte los recursos y lanza los **executors** en los workers, procesos de larga duración que guardan particiones en RAM y leen HDFS. El driver define los RDD, invoca las acciones y rastrea el linaje.
>
> Las transformaciones forman un **DAG** que se compila en **stages**; cada stage es una secuencia de tasks, **una task por partición**, y los límites entre stages son los **shuffles**.
>
> En el shuffle cada map task escribe a su disco local (buffer → derrames → archivo + índice) y cada reduce task va a buscarlo por red: es una operación *all-to-all* y el cuello de botella real del escalamiento.
>
> **Speedup** `S(p) = T(1)/T(p)`: cuánto se acelera al comprar máquinas. **Eficiencia** `E(p) = S(p)/p`: cuánto de esa ganancia se aprovecha por nodo. **Scaleout**: cuántas máquinas hacen falta para mantener la velocidad cuando crecen datos y usuarios.
>
> El speedup no es lineal por la fracción serial del job, el costo de shuffle y de red, la serialización, el desbalance de particiones y el arranque de las JVM; por eso el informe reporta tiempos, speedup, CPU y memoria (htop) del clúster frente al nodo único.

**(c) Datos que el profesor espera ver.**

- `driver`, `SparkContext`, `cluster manager` (YARN), `executors` en los workers.
- `DAG → stages → tasks` (una task por partición); el shuffle marca el corte de stage.
- `S(p) = T1/Tp` · `E(p) = S(p)/p` · scaleout (máquinas necesarias al crecer los datos).
- Shuffle = escritura a disco local + lectura remota (all-to-all); Uber: 95 % de su cómputo en Spark,
  miles de TB de shuffle por día, servicio Zeus.
- En el clúster del curso: master = NameNode + Spark Master; esclavos = DataNode + Spark Worker;
  Spark 3.5.8 sobre Hadoop 3.3.6, `spark.master yarn`, `deployMode client`.

**(d) Fuente.** `material/teoria/09 SparkMapReduce_es.pdf` p. 15, 48, 54 ·
`material/teoria/09 RDD_v02.pdf` p. 15–16 · `material/teoria/11 Uber_v07_.pdf` p. 16–26 ·
`material/teoria/09 SparkMllibBasices.pdf` p. 7–8 · `material/teoria/GuiaSpark.pdf` p. 1–4 ·
`material/Finalcc531_262.txt` (Parte 2: master con NameNode + Spark Master; tablas de speedup).

---

## Tabla de fórmulas (copiables a mano)

Notación: `n` casos, `y` valor real, `ŷ` valor predicho, `ȳ` media de `y`, `p` número de nodos,
`T1` tiempo en 1 nodo, `Tp` tiempo con `p` nodos.

| Métrica | Fórmula | Lectura |
|---|---|---|
| Speedup | `S(p) = T1 / Tp` | cuántas veces más rápido con p nodos |
| Eficiencia | `E(p) = S(p) / p = T1 / (p · Tp)` | fracción de la ganancia aprovechada por nodo (×100 = %) |
| Accuracy | `(TP + TN) / (TP + TN + FP + FN)` | proporción de aciertos; engaña con clases desbalanceadas |
| Precisión | `TP / (TP + FP)` | de lo que marqué positivo, cuánto lo era |
| Recall | `TP / (TP + FN)` | de lo positivo real, cuánto encontré |
| F1 | `2 · P · R / (P + R) = 2TP / (2TP + FP + FN)` | media armónica de precisión y recall |
| MSE | `(1/n) · Σ (yᵢ − ŷᵢ)²` | error al cuadrado, unidades² |
| RMSE | `√MSE = √[ (1/n) · Σ (yᵢ − ŷᵢ)² ]` | error en unidades de la variable |
| MAE | `(1/n) · Σ abs(yᵢ − ŷᵢ)` | error medio absoluto, robusto a outliers |
| R² | `1 − SSres/SStot = 1 − Σ(yᵢ−ŷᵢ)² / Σ(yᵢ−ȳ)²` | varianza explicada; 1 perfecto, 0 = media, <0 peor que la media |
| Silhouette | `s(i) = (b(i) − a(i)) / max(a(i), b(i))` | a = distancia media intra-grupo, b = al grupo vecino; −1 a 1, más alto mejor |
| WSSSE (KMeans) | `Σ_k Σ_{x∈Ck} dist²(x, μk)` | suma de distancias al cuadrado al centroide; baja siempre al subir k |

- Matriz de confusión: `TP` = real+ predicho+, `FP` = real− predicho+, `FN` = real+ predicho−,
  `TN` = real− predicho−.
- `speedup` y `scaleout` están definidos en el material (`09 SparkMllibBasices.pdf` p. 8).
  Las fórmulas de accuracy, precisión, recall, F1, MSE, RMSE, MAE, R² y silhouette **no aparecen
  desarrolladas** en las diapositivas: el examen las pide por nombre (`Finalcc531_262.txt`, Parte 2)
  y su forma es la estándar (completar con conocimiento general).

---

## Preguntas de reserva

### R1 — `spark.ml`: Transformer, Estimator, Pipeline y métricas

**Pregunta.** ¿Qué diferencia hay entre Transformer y Estimator? ¿Por qué existe la API Pipeline y qué
métricas reporta para clasificación y regresión?

**Respuesta.** Transformer: `DataFrame → DataFrame`, implementa `transform()` (VectorAssembler,
StringIndexer ya ajustado, todo modelo entrenado). Estimator: `DataFrame → Modelo`, implementa `fit()`
(StringIndexer sin ajustar, LogisticRegression, KMeans, el propio Pipeline). El Pipeline es un
Estimator: `pipeline.fit(df)` ajusta los stages en orden y devuelve un `PipelineModel` que se aplica
con `transform()` a datos nuevos. Existe por tres puntos críticos: muchos RDD intermedios (se pasa a
DataFrame), un script no se reutiliza (se encapsula en etapas) y ajustar parámetros es pesado (Grid
Search + Cross Validation: `numFeatures = 10, 100, 1000` × `regParam = 0.1, 0.01` = 6 combinaciones,
cada una evaluada en 3 pliegues y promediada). Clasificación: accuracy, precisión, recall, F1;
regresión: RMSE, MSE, MAE, R². `spark.ml` es la API nueva (DataFrames, desde Spark 1.2) y `spark.mllib`
la antigua (RDD, en mantenimiento).

**Datos.** `DataFrame → DataFrame` / `DataFrame → Model` · `fit`/`transform` · `PipelineModel` ·
6 combinaciones × 3 pliegues · `spark.ml` desde 1.2.
**Fuente.** `09 SparkMllibBasices.pdf` p. 12–18, 29–33.

### R2 — Spark Streaming

**Pregunta.** ¿Cómo procesa Spark Streaming un flujo de datos y por qué se dice que es «micro-batch»?

**Respuesta.** Spark Streaming divide el flujo en vivo en lotes de X segundos y ejecuta el cálculo como
una serie de jobs batch pequeños y deterministas; Spark trata cada lote como un RDD y lo procesa con
las mismas operaciones. La abstracción es el **DStream**: una secuencia de RDD, uno por lote. Con
tamaños de lote de ½ segundo la latencia es de ~1 segundo, y se integra con batch e interactivo en el
mismo motor. Absorbe flujos de Kafka, Flume y ZeroMQ; las transformaciones (`flatMap`) crean nuevos
DStreams y las operaciones de salida (`saveAsHadoopFiles`) escriben cada lote a HDFS. La ventaja sobre
los sistemas por evento (Storm) es la tolerancia a fallos del estado: si un nodo muere, el lote se
recalcula por linaje en vez de perderse.

**Datos.** DStream = secuencia de RDD · lote ½ s, latencia ~1 s · Kafka/Flume/ZeroMQ · transformación
vs operación de salida · linaje para el estado.
**Fuente.** `13 Spark.pdf` p. 2, 12–13, 18–22.

### R3 — Catálogo, bases lógicas y Parquet (Parte 2)

**Pregunta.** ¿Cómo organiza Spark SQL los datos en bases de datos lógicas y qué papel cumplen Hive y
el formato Parquet?

**Respuesta.** El punto de entrada es `SparkSession`, que desde Spark 2.0 trae soporte integrado de
Hive: consultas HiveQL, UDF de Hive y lectura de tablas de Hive. Sobre él se crean DataFrames desde
archivos (JSON, CSV, Parquet), desde tablas de Hive o desde RDD, y se registran **vistas temporales**
(`createOrReplaceTempView`) para consultarlas con `spark.sql("SELECT ...")`. Una **base de datos
lógica** es un namespace del catálogo: agrupa tablas con nombre y esquema, pero los archivos viven en
HDFS en formato Parquet (columnar, comprimido, con esquema). El ELT del examen carga el CSV crudo,
lo escribe en Parquet sobre HDFS y desde ahí crea las tablas de la base `.db` que consumen el análisis
y el ML.

**Datos.** `SparkSession` · soporte Hive desde Spark 2.0 · vista temporal vs tabla del catálogo ·
Parquet en HDFS · HiveQL. El **Hive Metastore** (servicio que guarda el catálogo, puerto 9083, Derby
embebido o MySQL) no está en las diapositivas: (completar con conocimiento general).
**Fuente.** `09 SparkSqlDataframees.pdf` p. 8, 16–18, 21 · `01 Hadoop A_v12.pdf` p. 14 ·
`GuiaSpark.pdf` p. 4–5 (lectura de archivos desde HDFS).

### R4 — BI, datamart e indicadores

**Pregunta.** ¿Qué es Inteligencia de Negocios y cómo se relaciona con el Data Warehouse, el datamart
y la minería de datos?

**Respuesta.** BI es el proceso de transformar datos en información y la información en conocimiento,
con técnicas y herramientas que apoyan la toma de decisiones. Se ordena por plazos: corto plazo →
OLTP y datos operativos; mediano plazo → Data Warehouse y OLAP (decisiones tácticas); largo plazo →
minería de datos (agrupamiento, clasificación, reglas de asociación) para pronóstico y estrategia. El
DW es la fuente única y no volátil que alimenta ese esquema; el **datamart** es su versión
departamental, con estructura óptima para un área de negocio, alimentado desde el DW o desde varias
fuentes. Los indicadores (KPI) son sumarizaciones sobre hechos y se presentan en reportes y tableros.
Diferencia fina: la minería de datos busca patrones que ya existen en los datos; el machine learning
usa algoritmos de reconocimiento de patrones para resolver el problema sin programar cada paso.

**Datos.** Dato → información → conocimiento · corto/mediano/largo plazo · datamart departamental ·
KPI = sumarización sobre hechos · minería ≠ ML.
**Fuente.** `05 C_BI_v11.pdf` p. 16–21, 30–34 · `05 B_OLAP.pdf` p. 29 (indicadores) ·
`04 DataAnalyticDataMining_v15_es.pdf` p. 15–17.

---

## Índice de fuentes citadas

| Archivo en `exam_final/material/teoria/` | Páginas usadas |
|---|---|
| `01 Hadoop A_v12.pdf` | 13–14, 22–23, 26, 28–33 |
| `02 MapReduce_v22.pdf` | 2–3, 10–18 |
| `02 BigDataWordCount.pdf` | 20, 24–25 |
| `07 GFS01_v03.pdf` | 6–7, 9–16, 19–21, 28, 32–34 |
| `05 B_OLAP.pdf` | 15–40 |
| `05 C_BI_v11.pdf` | 14, 16–21, 30–34 |
| `Data warehouse HB 261.pdf` | 3, 7, 8 |
| `04 LakeVsLakeHouse_v03ppt.pdf` | 2–3, 10 |
| `Data Lakehouse.pdf` | 3–11, 16–17 |
| `Lakehouse Andy Aguilar.pdf` | 2–4 |
| `04 DataAnalyticDataMining_v15_es.pdf` | 15–17 |
| `09 RDD_v02.pdf` | 3–6, 15–16, 22, 27, 30, 32–34 |
| `09 SparkMapReduce_es.pdf` | 3–4, 9, 14–15, 17, 19–20, 48–54 |
| `09 SparkSqlDataframees.pdf` | 2, 8, 11, 13–18, 21 |
| `09 SparkMllibBasices.pdf` | 7–8, 12–18, 29–33 |
| `13 Spark.pdf` | 2, 12–13, 18–22 |
| `11 Uber_v07_.pdf` | 7, 16–26 |
| `Instalacion_y_Configuracion_de_Hadoop_3_en_cluster_de_nodos.pdf` | 1, 2, 5 |
| `GuiaSpark.pdf` | 1–5 |
| `F1 SILABO_262_cc531.pdf` | 1–3 (semanas y fórmula `PF = (EP+EF+PL1)/3`) |
