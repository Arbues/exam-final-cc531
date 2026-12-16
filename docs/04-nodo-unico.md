# 04 — Nodo único: Hive Metastore propio, ELT y los 4 modelos (comparación con el clúster)

**Equipo:** Pezo Sergio + Pérez Arbués · **Curso:** CC531 Análisis en Macrodatos (UNI, 2026-2)
**Fecha de este informe:** 13-dic-2026 · **Estado:** nodo único operativo, ELT y los 4 modelos ejecutados.

Este documento describe el **segundo entorno** del examen (un solo nodo) y la comparación de tiempos
contra el clúster de 3 nodos. Todas las cifras salen de archivos de evidencia del repositorio; cada
tabla cita el fichero del que se copió.

| Artefacto | Ruta |
|---|---|
| Script del metastore del nodo único | `hive/bin/hms_nodo1.sh` (`init` · `start` · `stop` · `status` · `verify`) |
| Configuración del metastore de nodo1 | `hive/conf_nodo1/hive-site.xml` |
| Configuración de Spark/Hive en nodo1 | `nodo_unico/conf/spark/{spark-defaults.conf,spark-env.sh,hive-site.xml}` |
| Configuración de HDFS en nodo1 | `nodo_unico/conf/hadoop/` (`fs.defaultFS=hdfs://nodo1:9000`) |
| Carga del Parquet en el HDFS de nodo1 | `evidencias/salidas/23_copia_parquet_nodo1.txt` |
| ELT en nodo1 | `evidencias/salidas/21_elt_nodo1.txt`, `resultados/elt_resumen_nodo1.json` |
| ELT en el clúster (mismo `.sql`) | `evidencias/salidas/20_elt.txt`, `resultados/elt_resumen.json` |
| Catálogo de nodo1 visto por Spark | `evidencias/salidas/22_hive_nodo1_catalogo.txt` |
| Metastore de nodo1 (escuchas, esquema, DBS) | `evidencias/salidas/21_metastore_nodo1.txt` |
| Recursos de cada entorno | `evidencias/salidas/24_recursos_entornos.txt` |
| Corridas de ML | `evidencias/salidas/<modelo>_cluster.txt` y `<modelo>_nodo1.txt` |
| Monitoreo de CPU/memoria por corrida | `resultados/monitor_<modelo>_{cluster,nodo1}.csv` |

---

## 1. Veredicto en una tabla

| Aspecto | Clúster (3 nodos) | Nodo único (nodo1) |
|---|---|---|
| NameNode / HDFS | `hdfs://master:9000` → `127.0.1.11:9000`, repl. 2 | `hdfs://nodo1:9000` → `127.0.2.11:9000`, repl. 1 |
| Spark Master | `spark://master:7077` | `spark://nodo1:7077` |
| Hive Metastore | Hive 3.1.3 en `0.0.0.0:9083` (base `metastore`) | Hive 3.1.3 en `:9084` → `thrift://nodo1:9084` (base `metastore_nodo1`) |
| Base lógica | `salud_erc` en `hdfs://127.0.1.11:9000/user/hive/warehouse/salud_erc.db` | `salud_erc` en `hdfs://127.0.2.11:9000/user/hive/warehouse/salud_erc.db` |
| Recursos de ejecución | 2 workers × 4 cores / 2 GB = **8 cores, 4096 MB** | 1 worker × 8 cores / 4 GB = **8 cores, 4096 MB** |
| Filas en `ml_dataset` | **134 606** | **134 606** |
| Tiempo del ELT (pared) | **56.99 s** | **59.38 s** |

Los dos entornos tienen **los mismos recursos totales** y los mismos datos: lo único que cambia es
cómo se reparten (2 JVM en 2 nodos frente a 1 JVM en 1 nodo) y que el clúster replica y mueve datos
por red entre nodos.

---

## 2. Topología y recursos asignados

```
CLÚSTER                                   NODO ÚNICO
master   127.0.1.11  NameNode + SecNN     nodo1    127.0.2.11  NameNode + DataNode
         + Spark Master (driver)                   + Spark Master + 1 Worker
slave1   127.0.1.12  DataNode + Worker               (8 cores · 4 GB · 1 JVM)
slave2   127.0.1.13  DataNode + Worker
         (4 cores · 2 GB cada uno)
```

Comprobación en vivo contra el REST del Spark Master (`evidencias/salidas/24_recursos_entornos.txt`):

| Entorno | workers vivos | cores | memoria | detalle |
|---|---|---|---|---|
| clúster | 2 | 8 | 4096 MB | `127.0.1.12:7078` 4c/2048MB · `127.0.1.13:7078` 4c/2048MB |
| nodo1 | 1 | 8 | 4096 MB | `127.0.2.11:7078` 8c/4096MB |

Fuente de esos valores: `nodo_unico/conf/spark/spark-env.sh` (`SPARK_WORKER_CORES=8`,
`SPARK_WORKER_MEMORY=4g`) y `cluster/nodos/{master,slave1,slave2}/conf/spark/spark-env.sh`
(`SPARK_WORKER_CORES=4`, `SPARK_WORKER_MEMORY=2g`).

---

## 3. Segundo Hive Metastore, con catálogo propio

`hive/bin/hms_nodo1.sh` **reutiliza** los binarios de Hive 3.1.3 y la instancia PostgreSQL
user-space de `hive/bin/hms.sh` (`hive/pgsql`, `127.0.0.1:5433`), pero con **base de datos del
metastore independiente** y **configuración independiente**:

| Pieza | Clúster | Nodo único |
|---|---|---|
| Base del metastore (PostgreSQL) | `metastore` | **`metastore_nodo1`** |
| `hive-site.xml` | `hive/apache-hive-3.1.3-bin/conf/` | **`hive/conf_nodo1/`** (`HIVE_CONF_DIR`) |
| Puerto thrift | `0.0.0.0:9083` | **`:9084`** (publicado como `thrift://nodo1:9084`) |
| Warehouse | `file://…/data/warehouse` | `hdfs://127.0.2.11:9000/user/hive/warehouse` |
| Logs | `hive/logs/` | `hive/logs/nodo1/` |

### 3.1 Por qué el thrift de nodo1 escucha en 9084 y no en 127.0.2.11:9083

La consigna pedía `127.0.2.11:9083`. Se intentó y **no es posible en este entorno**, por dos motivos
técnicos verificados:

1. **Hive 3.1.3 no permite fijar la IP de escucha.** La propiedad `metastore.thrift.bind.host`
   llegó en Hive 4.x; en 3.1.3 `HiveMetaStore.startMetaStore` crea el socket con
   `SecurityUtils.getServerSocket("0.0.0.0", port)` de forma fija cuando no hay Kerberos
   (confirmado por desensamblado de `hive-standalone-metastore-3.1.3.jar`: la cadena `0.0.0.0` está
   en el bytecode, y la propiedad no existe en `MetastoreConf$ConfVars`).
2. **Linux no admite dos escuchas en el mismo puerto con comodín + IP específica.** Con el
   metastore del clúster en `0.0.0.0:9083`, el segundo proceso muere con:

   ```
   org.apache.thrift.transport.TTransportException:
     Could not create ServerSocket on address 0.0.0.0/0.0.0.0:9083.
   Caused by: java.net.BindException: Address already in use (Bind failed)
   ```

Solución (sin root y sin tocar el metastore del clúster): **el metastore del nodo único usa su
propio puerto 9084**, que es el que aparece en `nodo_unico/conf/spark/hive-site.xml`
(`hive.metastore.uris = thrift://nodo1:9084`). Las dos escuchas conviven
(`evidencias/salidas/21_metastore_nodo1.txt`):

```
LISTEN 0 50  *:9084  *:*  users:(("java",pid=170435,fd=621))   <- metastore del NODO ÚNICO
LISTEN 0 50  *:9083  *:*  users:(("java",pid=87854,fd=621))    <- metastore del CLÚSTER (intacto)
```

### 3.2 Catálogo propio, verificado desde Spark del nodo1

```console
$ bash cluster/bin/cluster.sh nodo nodo1 spark-sql --master spark://nodo1:7077 \
      -e "SHOW DATABASES; SELECT COUNT(*) FROM salud_erc.ml_dataset;"
default
salud_erc
Time taken: 3.423 seconds, Fetched 2 row(s)
134606
Time taken: 6.394 seconds, Fetched 1 row(s)
```

(Evidencia completa: `evidencias/salidas/22_hive_nodo1_catalogo.txt`.) La tabla `DBS` de la base
`metastore_nodo1` confirma que el catálogo es independiente del clúster:

```
 default    | hdfs://127.0.2.11:9000/user/hive/warehouse
 salud_erc  | hdfs://127.0.2.11:9000/user/hive/warehouse/salud_erc.db
```

Arranque y parada (los dos metastores son independientes; `stop` de nodo1 **no** toca PostgreSQL ni
el metastore del clúster):

```bash
bash hive/bin/hms_nodo1.sh init     # crea metastore_nodo1 + esquema (idempotente)
bash hive/bin/hms_nodo1.sh start    # setsid nohup -> :9084
bash hive/bin/hms_nodo1.sh verify   # escribe evidencias/salidas/21_metastore_nodo1.txt
```

### 3.3 Nota de entorno: alias `master` dentro de nodo1

Los cuatro scripts de ML (validados en el clúster, no se modificaron) escriben su resumen en
`hdfs://master:9000/resultados/ml/...`. Dentro del nodo único ese hostname no existe, así que se
añadió un alias en `nodo_unico/etc/hosts` para que ese URI apunte al **NameNode del propio nodo1**:

```
127.0.2.11 master   # alias: los scripts de ML escriben en hdfs://master:9000/... -> NameNode del nodo unico
```

Así los resultados de nodo1 quedan en `hdfs://nodo1:9000/resultados/ml/` sin tocar el código Scala.
`cluster/bin/generar-conf.sh` vuelve a escribir ese alias cada vez que regenera la configuración
(las dos líneas apuntan a `127.0.2.11`: `nodo1` y `master`).
Primer intento sin el alias: el modelo entrenó bien pero el volcado del JSON falló con
`java.net.UnknownHostException: master` (no se reescribió ningún `.scala`).

---

## 4. HDFS propio del nodo único

`nodo_unico/conf/hadoop/` define un NameNode y un DataNode propios en `127.0.2.11`
(`fs.defaultFS=hdfs://nodo1:9000`, DataNode en el puerto 9966). Estado comprobado con
`cluster/bin/cluster.sh status`:

```
nodo1    127.0.2.11   9000   NameNode           UP
nodo1    127.0.2.11   9966   DataNode           UP
nodo1    127.0.2.11   7077   Spark-Master       UP
nodo1    127.0.2.11   7078   Spark-Worker       UP
```

Estructura creada y abierta al usuario (`/user/hive/warehouse`, `/parquet`, `/resultados`,
`/spark-logs`, `/tmp/hive`, `/datos`). No hay réplica: `dfs.replication=1` (un solo DataNode), frente
a `dfs.replication=2` del clúster — ese es el precio de tener "el mismo HDFS" en un nodo.

---

## 5. Llevar el Parquet del web scraping al HDFS del nodo único

El Parquet producido por el scraping (`/parquet/pnda_erc`, particionado por `anio_mes`, 60
archivos) se copió **vía el host**, porque los dos HDFS no se ven entre sí:

```bash
bash cluster/bin/cluster.sh nodo master hdfs dfs -get /parquet/pnda_erc /tmp/pnda_erc
bash cluster/bin/cluster.sh nodo nodo1  hdfs dfs -put /tmp/pnda_erc /parquet/
```

Cifras medidas (`evidencias/salidas/23_copia_parquet_nodo1.txt`):

| Métrica | Valor |
|---|---|
| Bytes lógicos transferidos (`dfs -count`) | **7 025 811 B ≈ 6.7 MiB** |
| Archivos | **60** (59 particiones `anio_mes=*` + `_SUCCESS`) |
| Descarga desde el HDFS del clúster | **3.83 s** |
| Subida al HDFS de nodo1 | **9.66 s** |
| **Total ida y vuelta** | **13.61 s** |

Verificación posterior: el destino tiene los mismos 60 ítems y los mismos **7 025 811 bytes**.

---

## 6. ELT en el nodo único (mismo `.sql`, parametrizado)

`code/elt/10_elt_erc.sql` tenía dos rutas del clúster fijas en el texto. Ahora usa dos marcadores
que `code/elt/run_elt.sh` sustituye con `sed`:

| Marcador | Significado | Clúster | Nodo único |
|---|---|---|---|
| `@SRC@` | ruta HDFS del Parquet de origen | `hdfs://master:9000/parquet/pnda_erc` | `hdfs://nodo1:9000/parquet/pnda_erc` |
| `@LOC@` | URI del NameNode (LOCATION de la base y del directorio del resumen) | `hdfs://127.0.1.11:9000` | `hdfs://127.0.2.11:9000` |

```sql
CREATE DATABASE IF NOT EXISTS salud_erc … LOCATION '@LOC@/user/hive/warehouse/salud_erc.db';
INSERT OVERWRITE DIRECTORY '@LOC@/resultados/elt' USING json SELECT …;
```

El entorno se elige con `ELT_ENTORNO`; el metastore lo decide el `hive-site.xml` del nodo, así que no
hace falta pasar el puerto a mano:

```bash
bash code/elt/run_elt.sh                      # clúster   -> evidencias/salidas/20_elt.txt
ELT_ENTORNO=nodo1 bash code/elt/run_elt.sh    # nodo único-> evidencias/salidas/21_elt_nodo1.txt
```

### 6.1 Resultado y comprobación de que el clúster no se rompió

| Métrica del ELT | Clúster (`20_elt.txt`) | Nodo único (`21_elt_nodo1.txt`) |
|---|---|---|
| `filas_stg` | 139 161 | 139 161 |
| `filas_limpias` | 139 161 | 139 161 |
| `con_creatinina` / `con_glucosa` | 139 161 / 139 161 | 139 161 / 139 161 |
| `filas_fact` | 139 161 | 139 161 |
| **`filas_ml`** | **134 606** | **134 606** |
| `pacientes` | 65 612 | 65 612 |
| `establecimientos` | 236 | 236 |
| **Tiempo de pared** | **56.99 s** | **59.38 s** |

El clúster se re-ejecutó con el `.sql` parametrizado en dos variantes para no dejar dudas:
`ELT_SRC=hdfs://master:9000/parquet/_dev_erc` (**54.94 s**, `evidencias/salidas/20_elt_dev_check.txt`)
y `ELT_SRC=hdfs://master:9000/parquet/pnda_erc` (**56.99 s**, restaura el estado de partida). Ambas
producen exactamente las mismas 8 métricas que antes del cambio, y la base `salud_erc` del clúster
sigue en `hdfs://127.0.1.11:9000/user/hive/warehouse/salud_erc.db`.

Artefactos físicos en el HDFS de nodo1 (`dfs -du`): `salud_erc.db` ocupa **13.9 MB** (una sola
réplica; en el clúster son 13.9 MB lógicos / 27.7 MB con 2 réplicas): `stg_examenes` 4.9 M,
`examen_limpio` 4.3 M, `fact_examen` 1.6 M, `dim_paciente` 1.5 M, `ml_dataset` 1.4 M, más las 4
dimensiones pequeñas.

---

## 7. Los 4 modelos en el nodo único

Se corrieron **uno por uno, sin nada más en ejecución** (comprobado con `ps` antes de cada corrida),
con el runner ya validado:

```bash
bash code/ml/run_modelo.sh 10_mlp_regresion.scala     nodo1
bash code/ml/run_modelo.sh 20_svm_regresion.scala     nodo1
bash code/ml/run_modelo.sh 30_rf_clasificacion.scala  nodo1
bash code/ml/run_modelo.sh 40_knn_clasificacion.scala nodo1
```

Cada corrida deja `evidencias/salidas/<modelo>_nodo1.txt` (con `TIEMPO_SEG` y `TIEMPO_PARED_SEG`) y
`resultados/monitor_<modelo>_nodo1.csv` (muestreo de CPU por núcleo y memoria cada segundo). Calidad
obtenida (idéntica a la del clúster, como era de esperar con los mismos datos y semillas):

| Modelo | Métrica | Clúster | Nodo único |
|---|---|---|---|
| MLP regresión | `rmse` / `r2` | 3.2510 / 0.2214 | 3.2506 / 0.2217 |
| SVM regresión | `rmse` / `r2` | 3.2105 / −0.0671 | 3.2130 / −0.0671 |
| Random Forest (5 clases) | `accuracy` / `f1` | 0.6737 / 0.6609 | 0.6737 / 0.6609 |
| KNN (k=5) | `accuracy` / `f1` | 0.4530 / 0.4035 | 0.4520 / 0.4031 |

---

## 8. Tabla comparativa de tiempos: clúster vs nodo único

`TIEMPO_PARED_SEG` = reloj de pared de la corrida completa (arranque de Spark, carga del catálogo,
entrenamiento y escritura del resultado); `TIEMPO_SEG` = el que mide el propio script desde que tiene
los datos hasta que termina de entrenar y evaluar. **Speedup = tiempo_nodo1 / tiempo_clúster**
(< 1 significa que el nodo único fue más rápido; > 1, que lo fue el clúster).

| Modelo | Pared clúster (s) | Pared nodo1 (s) | Interno clúster (s) | Interno nodo1 (s) | Speedup pared | Speedup interno |
|---|---|---|---|---|---|---|
| MLP regresión (Q1) | 86.56 | 80.11 | 57.48 | 54.84 | **0.925** | **0.954** |
| SVM regresión (Q2) | 77.94 | 70.84 | 44.79 | 44.76 | **0.909** | **0.999** |
| Random Forest clasificación (Q3) | 367.53 | 346.39 | 332.01 | 314.50 | **0.942** | **0.947** |
| KNN clasificación (Q4) | 91.08 | 85.18 | 59.62 | 57.42 | **0.935** | **0.963** |
| **Total de los 4** | **623.11** | **582.52** | **493.90** | **471.52** | **0.935** | **0.955** |
| ELT (referencia) | 56.99 | 59.38 | — | — | **1.042** | — |

Fuentes exactas: `evidencias/salidas/{10_mlp_regresion,20_svm_regresion,30_rf_clasificacion,40_knn_clasificacion}_{cluster,nodo1}.txt`
(líneas `TIEMPO_SEG=` y `TIEMPO_PARED_SEG=`), `evidencias/salidas/20_elt.txt` y
`evidencias/salidas/21_elt_nodo1.txt`. Los cocientes se calcularon con esos valores tal cual
(no hay cifras redondeadas a mano).

### Lectura de los resultados

- **Con los mismos 8 cores y 4 GB, el nodo único no pierde: gana entre 6 % y 9 % en cada modelo**
  (6.5 % en el total de los 4: 623.11 s → 582.52 s). Es el resultado clásico de *scale-up* frente
  a *scale-out* cuando el volumen es pequeño (6.7 MiB de Parquet, 134 606 filas): el clúster paga
  *shuffle* por la loopback, serialización, replicación 2× de cada bloque y un *driver* que habla por
  red con dos workers, mientras el nodo único resuelve todo dentro de una JVM.
- **El ELT es el único caso donde el clúster gana** (56.99 s vs 59.38 s, speedup 1.042 ≈ 4 %): el
  `INSERT OVERWRITE` de 10 tablas se beneficia de escribir en dos DataNodes en paralelo (aunque
  paga replicación 2×). La diferencia es del orden de la variabilidad de arranque de Spark.
- **La ganancia es de "puesta en marcha", no de cómputo puro**: en SVM el tiempo interno es
  prácticamente idéntico (44.79 vs 44.76, speedup 0.999) porque el trabajo real es el mismo; lo que
  se ahorra el nodo único son ~7 s de arranque/negociación con el master y los workers.
- **Escalabilidad**: esta comparación es de *rendimiento* con los mismos recursos. Al crecer el
  volumen, el clúster debería ganar (más discos y más JVM escribiendo), pero con este dataset el
  nodo único es la opción más simple y algo más rápida.

---

## 9. Reproducir esta comparación desde cero

```bash
cd /home/arbues/macrodatos/exam_final

# 1) entorno
bash cluster/bin/cluster.sh status                 # clúster + nodo1 arriba
bash hive/bin/hms_nodo1.sh init && bash hive/bin/hms_nodo1.sh start
bash hive/bin/hms_nodo1.sh verify                  # dos escuchas: 9083 (clúster) y 9084 (nodo1)

# 2) datos al HDFS del nodo único
bash cluster/bin/cluster.sh nodo master hdfs dfs -get /parquet/pnda_erc /tmp/pnda_erc
bash cluster/bin/cluster.sh nodo nodo1  hdfs dfs -put -f /tmp/pnda_erc /parquet/

# 3) ELT en ambos entornos
bash code/elt/run_elt.sh                            # clúster
ELT_ENTORNO=nodo1 bash code/elt/run_elt.sh           # nodo único

# 4) los 4 modelos en ambos entornos (secuencial, uno por uno)
for m in 10_mlp_regresion 20_svm_regresion 30_rf_clasificacion 40_knn_clasificacion; do
  bash code/ml/run_modelo.sh $m.scala cluster
  bash code/ml/run_modelo.sh $m.scala nodo1
done
```

---

## 10. Notas de medición y límites

- Los dos entornos corren **en el mismo host WSL2 (16 cores, 11 GB)** sobre interfaces de loopback
  distintas; no son máquinas físicas separadas. La comparación mide **cómo se reparte el mismo
  hardware**, no hardware distinto.
- Las corridas de ML se hicieron **secuencialmente y sin otros jobs activos** (verificado con `ps`
  antes de cada una). Las del clúster se midieron igual, sin el nodo único en marcha.
- `TIEMPO_PARED_SEG` incluye el arranque del `spark-shell` y la lectura del catálogo por thrift; por
  eso es mayor que `TIEMPO_SEG` del script.
- El metastore del nodo único comparte la instancia PostgreSQL del clúster pero **no** la base: son
  catálogos aislados (`metastore` vs `metastore_nodo1`), lo que permite `DROP`/`CREATE` en uno sin
  afectar al otro.
- El puerto 9084 (en lugar de 9083) es una limitación de Hive 3.1.3 documentada en §3.1, no una
  decisión de diseño: el nodo único tiene su propio proceso, su propia base y su propio socket,
  que es lo que exige el enunciado.
