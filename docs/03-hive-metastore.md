# 03 — Hive Metastore compartido sobre PostgreSQL

Metadatos del examen final CC531: un único Hive Metastore (HMS) para los tres nodos lógicos
del clúster (`master`, `slave1`, `slave2`), con el catálogo persistido en una instancia
PostgreSQL propia, todo en espacio de usuario (sin root, sin Docker, sin systemd).

Versiones exactas verificadas en esta máquina:

| Componente | Versión | Ruta |
|---|---|---|
| Apache Hive (distribución binaria) | **3.1.3** (`apache-hive-3.1.3-bin.tar.gz`, 326 940 667 B), esquema **3.1.0** | `hive/apache-hive-3.1.3-bin` |
| PostgreSQL (servidor + cliente) | **16.16-1.pgdg26.04+1** (repositorio PGDG de Ubuntu 26.04) | `hive/pgsql`, datos en `hive/pgdata` |
| Driver JDBC PostgreSQL | **42.7.4** (`postgresql-42.7.4.jar`, 1 086 687 B) | `hive/apache-hive-3.1.3-bin/lib` |
| JDK | **OpenJDK 11.0.33.1** | `/usr/lib/jvm/java-11-openjdk-amd64` |
| Cliente Hadoop (solo `bin/hadoop` y jars) | **3.3.6** | `.descargas/hadoop-3.3.6` (`HADOOP_HOME`) |
| Puerto PostgreSQL | **5433** (solo loopback) | — |
| Puerto del metastore (thrift) | **9083** (todas las interfaces) | — |
| Esquema en PostgreSQL | 74 tablas, `VERSION.SCHEMA_VERSION = 3.1.0` | base `metastore` |

### Elección de la versión de Hive

Se probaron las dos candidatas con el mismo OpenJDK 11 y el mismo PostgreSQL:

- **Hive 4.0.1**: `schematool -initSchema` creó el esquema 4.0.0 (83 tablas) y el metastore
  arrancó y respondió por thrift (`getAllDatabases() -> [default]`).
- **Hive 3.1.3**: `schematool -initSchema` creó el esquema 3.1.0 (74 tablas) y el metastore
  arrancó en el puerto 9084 (`Started the new metaserver on port [9084]`) sin errores.

Ambas funcionan en Java 11, así que la decisión no la toma el JDK sino el cliente que va a usar
el catálogo: **Spark 3.5.8**. La documentación de Spark 3.5
(`spark.apache.org/docs/3.5.6/sql-data-sources-hive-tables.html`) enumera para
`spark.sql.hive.metastore.version` solo `0.12.0`–`2.3.9` y `3.0.0`–`3.1.3`; Hive 4.0.1 no
aparece hasta Spark 4.0. Por eso el metastore del examen corre **Hive 3.1.3**, cuyo esquema
3.1.0 queda dentro del rango soportado por los tres nodos de Spark. La comparación completa,
con las salidas literales de cada intento, está en
`evidencias/salidas/hive_eleccion_version.txt`.

## 1. Arquitectura y papel de cada pieza

```
                    Spark SQL (master, slave1, slave2)
                              │  thrift://127.0.1.11:9083
                              ▼
      ┌───────────────────────────────────────────────┐
      │  Hive Metastore 3.1.3  (proceso java, :9083)  │  <- un solo servicio, compartido
      │  catálogo: default, examen_cc531, ...         │
      └───────────────────┬───────────────────────────┘
                          │  JDBC (JDO/DataNucleus) jdbc:postgresql://127.0.0.1:5433/metastore
                          ▼
      ┌───────────────────────────────────────────────┐
      │  PostgreSQL 16.16  (hive/pgsql, :5433)        │  <- 74 tablas: DBS, TBLS, COLUMNS_V2,
      │  base 'metastore', esquema 3.1.0              │     PARTITIONS, SDS, ROLES, ...
      └───────────────────────────────────────────────┘
                     warehouse: file://…/data/warehouse
```

- **El metastore es el catálogo lógico**: registra qué bases de datos, tablas, columnas,
  particiones, vistas, roles y privilegios existen y dónde está su almacenamiento físico.
  Los datos en sí (Parquet) viven en el warehouse, no en PostgreSQL.
- **Un solo metastore para tres nodos**: los tres procesos de Spark apuntan su
  `hive.metastore.uris` al mismo servicio (`thrift://127.0.1.11:9083`). No hay copia de
  metadatos por nodo: la consistencia la da el servicio único y la transaccionalidad de
  PostgreSQL. Una base creada desde `master` es visible de inmediato en `slave1` y `slave2`.
- **Thrift (9083) es el protocolo del catálogo, no el de consulta SQL**: es un RPC binario
  (servicio `HiveMetaStore`) con operaciones como `get_all_databases`, `create_database`,
  `drop_database`, `get_table`. Un cliente `jdbc:hive2://…:9083` no conecta nunca: el protocolo
  SQL (HiveServer2) vive en el puerto 10000. El cliente correcto para 9083 es
  `HiveMetaStoreClient` (Java) o cualquier stub generado del `.thrift` del metastore.
- **PostgreSQL respalda el catálogo**: el metastore no guarda estado propio. Si el proceso
  muere, al reiniciar reconstruye todo desde la base; por eso el catálogo sobrevive a los
  reinicios y es el mismo para los tres nodos.

## 2. Instalación de PostgreSQL en espacio de usuario

Ubuntu 26.04 solo trae el cliente (`postgresql-client-18`); el servidor no está instalado y no
hay sudo. Se instala el 16 de PGDG dentro del proyecto:

```bash
cd /home/arbues/macrodatos/exam_final
mkdir -p hive/pgsql && cd .descargas
curl -fLO https://apt.postgresql.org/pub/repos/apt/pool/main/p/postgresql-16/postgresql-16_16.16-1.pgdg26.04+1_amd64.deb
curl -fLO https://apt.postgresql.org/pub/repos/apt/pool/main/p/postgresql-16/postgresql-client-16_16.16-1.pgdg26.04+1_amd64.deb

mkdir -p /tmp/pgroot
dpkg -x postgresql-16_16.16-1.pgdg26.04+1_amd64.deb /tmp/pgroot
dpkg -x postgresql-client-16_16.16-1.pgdg26.04+1_amd64.deb /tmp/pgroot
cp -a /tmp/pgroot/usr /home/arbues/macrodatos/exam_final/hive/pgsql/
cd /home/arbues/macrodatos/exam_final/hive/pgsql
ln -sfn usr/lib/postgresql/16/bin bin
ln -sfn usr/share/postgresql/16   share
ln -sfn usr/include/postgresql    include
ln -sfn usr/lib                    lib
./bin/postgres --version     # postgres (PostgreSQL) 16.16 (Ubuntu 16.16-1.pgdg26.04+1)
```

El árbol `usr/` y los symlinks no son cosméticos: los binarios de Debian se reubican
sustituyendo el prefijo `/usr` compilado, así que un `bin/` plano no encuentra
`share/postgresql/16/postgres.bki` y `initdb` falla.

Cluster propio en el puerto 5433 (el 5432 queda libre) con autenticación `trust` en loopback —
la instancia solo escucha en `127.0.0.1`, no sale del host:

```bash
./bin/initdb -D ../pgdata -U hive --encoding=UTF8 --locale=C \
    --auth-local=trust --auth-host=trust
cat >> ../pgdata/postgresql.conf <<'EOF'
port = 5433
listen_addresses = '127.0.0.1'
unix_socket_directories = '/home/arbues/macrodatos/exam_final/hive/pgsql/run'
max_connections = 100
timezone = 'America/Lima'
log_timezone = 'America/Lima'
EOF
./bin/pg_ctl -D ../pgdata -l ../logs/postgres.log -w start
./bin/createdb -h 127.0.0.1 -p 5433 -U hive -O hive -E UTF8 metastore
```

La base `metastore` nace vacía: el esquema lo crea `schematool` en el paso 5.

## 3. Instalación de Hive y del driver JDBC

```bash
cd /home/arbues/macrodatos/exam_final/.descargas
curl -fLO https://archive.apache.org/dist/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz
curl -fLO https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
tar xzf apache-hive-3.1.3-bin.tar.gz -C ../hive
cp postgresql-42.7.4.jar ../hive/apache-hive-3.1.3-bin/lib/
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/home/arbues/macrodatos/exam_final/.descargas/hadoop-3.3.6
```

Hive no trae driver de PostgreSQL: sin el jar en `lib/`, DataNucleus no encuentra
`org.postgresql.Driver` y el metastore muere en el arranque.

`HADOOP_HOME` solo se usa para `bin/hadoop` y sus jars (`share/hadoop`); no se arranca ningún
daemon de Hadoop desde aquí. El script lo autodetecta (`.descargas/hadoop-3.3.6`,
`cluster/hadoop-3.3.6`, `cluster/hadoop`, `~/macrodatos/hadoop`).

## 4. `hive-site.xml`

Archivo único de configuración, `hive/apache-hive-3.1.3-bin/conf/hive-site.xml` (lo genera
`hms.sh` de forma determinista):

```xml
<configuration>
  <property><name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:postgresql://127.0.0.1:5433/metastore</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name>
    <value>org.postgresql.Driver</value></property>
  <property><name>javax.jdo.option.ConnectionUserName</name><value>hive</value></property>
  <property><name>javax.jdo.option.ConnectionPassword</name><value>hive</value></property>

  <property><name>datanucleus.schema.autoCreateAll</name><value>false</value></property>
  <property><name>metastore.schema.verification</name><value>true</value></property>
  <property><name>metastore.schema.verification.record.version</name><value>false</value></property>

  <property><name>hive.metastore.uris</name><value>thrift://127.0.0.1:9083</value></property>
  <property><name>hive.metastore.port</name><value>9083</value></property>
  <property><name>metastore.thrift.port</name><value>9083</value></property>
  <property><name>metastore.thrift.bind.host</name><value>0.0.0.0</value></property>
  <property><name>hive.metastore.thrift.bind.host</name><value>0.0.0.0</value></property>

  <property><name>metastore.warehouse.dir</name>
    <value>file:///home/arbues/macrodatos/exam_final/data/warehouse</value></property>
  <property><name>hive.metastore.warehouse.dir</name>
    <value>file:///home/arbues/macrodatos/exam_final/data/warehouse</value></property>
  <property><name>metastore.catalog.default</name><value>hive</value></property>
  <property><name>hive.metastore.event.db.notification.api.auth</name><value>false</value></property>
</configuration>
```

Cada bloque cumple una función concreta:

1. **JDO** (`javax.jdo.option.*`): cómo llega el metastore a PostgreSQL (URL, driver, usuario y
   clave). DataNucleus es el ORM con el que Hive mapea sus objetos del catálogo a tablas.
2. **Esquema**: `datanucleus.schema.autoCreateAll=false` obliga a que el esquema lo cree
   `schematool` y no el ORM en caliente (evita esquemas a medio crear y carreras al arrancar);
   `metastore.schema.verification=true` hace que el servicio se niegue a arrancar si la base no
   tiene el esquema de su versión.
3. **Thrift**: puerto 9083 y bind `0.0.0.0`, de modo que el mismo proceso atiende `127.0.0.1`
   (verificación local) y `127.0.1.11` (IP del nodo `master` en el clúster).
4. **Warehouse**: raíz física de las tablas; aquí es el sistema de archivos del host,
   compartido por los tres nodos lógicos.
5. **Notificaciones**: sin autorización, porque no hay servicio de notificaciones externo.

## 5. Creación del esquema del catálogo (`schematool`)

```bash
cd /home/arbues/macrodatos/exam_final/hive/apache-hive-3.1.3-bin
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/home/arbues/macrodatos/exam_final/.descargas/hadoop-3.3.6
./bin/schematool -dbType postgres -initSchema
```

Salida real (`hive/logs/schematool-init.log`, líneas significativas entre el eco del script SQL):

```
Metastore connection URL:       jdbc:postgresql://127.0.0.1:5433/metastore
Metastore connection Driver :   org.postgresql.Driver
Metastore connection User:      hive
Starting metastore schema initialization to 3.1.0
Initialization script completed
schemaTool completed
```

El comando crea 74 tablas en la base `metastore`: `DBS`, `DATABASE_PARAMS`, `TBLS`,
`TABLE_PARAMS`, `COLUMNS_V2`, `SDS`, `SERDES`, `PARTITIONS`, `PARTITION_KEYS`, `ROLES`,
`DB_PRIVS`, `TBL_PRIVS`, `VERSION`, `SEQUENCE_TABLE`, `NOTIFICATION_LOG`, …

- La tabla `VERSION` guarda `SCHEMA_VERSION = 3.1.0`; es la referencia que consulta
  `schematool -info` y la que verifica `metastore.schema.verification` al arrancar.
- `SEQUENCE_TABLE` es la fuente de los `DB_ID`/`TBL_ID`: Hive no usa `SERIAL` de PostgreSQL,
  asigna identificadores con sus propias secuencias JDO. Por eso el esquema se crea solo con
  `schematool` y no con un `CREATE TABLE` manual.
- Toda la información del catálogo vive en estas tablas: borrar `hive/pgdata` equivale a borrar
  el catálogo completo, aunque los Parquet del warehouse sigan en disco.

Comprobación posterior:

```bash
./bin/schematool -dbType postgres -info
```

```
Metastore connection URL:       jdbc:postgresql://127.0.0.1:5433/metastore
Metastore connection Driver :   org.postgresql.Driver
Metastore connection User:      hive
Hive distribution version:      3.1.0
Metastore schema version:       3.1.0
schemaTool completed
```

Las dos versiones coinciden: el esquema está inicializado y corresponde a la distribución
instalada.

## 6. Arranque del servicio metastore

```bash
cd /home/arbues/macrodatos/exam_final/hive/apache-hive-3.1.3-bin
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/home/arbues/macrodatos/exam_final/.descargas/hadoop-3.3.6
export HADOOP_CLIENT_OPTS="-Xmx1024m -Dhive.log.dir=/home/arbues/macrodatos/exam_final/hive/logs"
setsid nohup ./bin/hive --service metastore > ../logs/metastore.log 2>&1 < /dev/null &
```

`--service metastore` ejecuta `org.apache.hadoop.hive.metastore.HiveMetaStore` mediante
`bin/ext/metastore.sh`; `setsid nohup` lo desacopla de la terminal (no hay systemd). El log de
log4j queda en `hive/logs/hive.log` (`-Dhive.log.dir`) y el de consola en
`hive/logs/metastore.log`.

El servicio tarda ~10 s en abrir el socket (inicializa Hikari, DataNucleus y el ObjectStore):

```
LISTEN 0  50  *:9083  *:*  users:(("java",pid=87854,fd=621))
```

`hive/bin/hms.sh start` hace exactamente eso y espera activamente hasta que el puerto responde.

## 7. Verificación real

`hive/bin/hms.sh verify` escribe `evidencias/salidas/hive_metastore_verificacion.txt`
(160 líneas) con nueve comprobaciones. Extracto literal:

| Comprobación | Salida real |
|---|---|
| PostgreSQL en 5433 | `127.0.0.1:5433 - accepting connections` |
| Proceso HMS | `87854 …/java -Dproc_jar --add-opens …` |
| Puerto 9083 | `LISTEN 0 50 *:9083 *:* users:(("java",pid=87854,fd=621))` |
| `nc -z 127.0.0.1 9083` | `Connection to 127.0.0.1 9083 port [tcp/*] succeeded!` |
| `nc -z 127.0.1.11 9083` (nodo `master`) | `Connection to 127.0.1.11 9083 port [tcp/*] succeeded!` |
| `schematool -info` | `Hive distribution version: 3.1.0` / `Metastore schema version: 3.1.0` |
| Esquema en PostgreSQL | 74 tablas, dueño `hive` |
| Peticiones servidas | `metastore.HiveMetaStore.audit: ugi=arbues … cmd=…` en el log |
| Cliente thrift | `getAllDatabases() -> [default, examen_cc531]`, `dropDatabase('examen_cc531') OK (ya existia, se recrea)`, `createDatabase('examen_cc531') OK` |
| Tablas de la base nueva | `getAllTables('examen_cc531') -> []` |
| Respaldo en PostgreSQL | `SELECT "NAME" FROM "DBS"` → `default`, `examen_cc531` |

El cliente thrift de la verificación es un programa Java mínimo que `hms.sh verify` compila en
`hive/bin/classes` (`ListMetastoreDbs`): abre un `HiveMetaStoreClient` contra
`thrift://127.0.0.1:9083`, lista las bases, borra y recrea la base lógica `examen_cc531`
(ejercitando `drop_database` y `create_database`) y consulta sus tablas. La prueba de que el
catálogo está respaldado en PostgreSQL es la última fila: la base creada por el cliente thrift
aparece en la tabla `DBS` de la base `metastore` leída directamente con `psql`.

Persistencia comprobada: tras `hms.sh stop` (apaga metastore y PostgreSQL) y `hms.sh start`,
`SELECT "NAME" FROM "DBS"` sigue devolviendo `default` y `examen_cc531`, y `schematool -info`
informa el mismo esquema 3.1.0.

## 8. Operación: `hive/bin/hms.sh`

| Subcomando | Efecto |
|---|---|
| `init` | Descarga lo que falte (debs de PostgreSQL, tarball de Hive, driver JDBC), extrae e `initdb` si no existe, arranca PostgreSQL, crea la base, escribe `hive-site.xml` e inicializa el esquema si aún no lo está. Idempotente. |
| `start` | PostgreSQL + `schematool -initSchema` si falta + servicio metastore en background, esperando al puerto 9083. |
| `stop` | Mata el metastore (pid file y patrón `HiveMetaStore`) y hace `pg_ctl -m fast stop`. |
| `status` | Estado de PostgreSQL, del puerto 9083 y del esquema. |
| `verify` | Regenera `evidencias/salidas/hive_metastore_verificacion.txt` con las nueve comprobaciones. |

Desde cero:

```bash
cd /home/arbues/macrodatos/exam_final
hive/bin/hms.sh init && hive/bin/hms.sh start && hive/bin/hms.sh verify
```

Ese camino se ejecutó de verdad: se movieron `hive/pgsql` y `hive/pgdata` a un lado (equivalente
a un host nuevo, con los `.deb` y el tarball ya en `.descargas`) y `hms.sh init` reconstruyó los
binarios de PostgreSQL, hizo `initdb`, creó la base, escribió `hive-site.xml` e inicializó el
esquema 3.1.0 (`[18:09:09] initdb`, `[18:09:12] base 'metastore' creada`, `[18:09:17]
inicializando esquema`, `[18:09:32] init completo`). Después, `start` y `verify` reprodujeron la
evidencia desde un catálogo vacío (`getAllDatabases() -> [default]` y la creación de
`examen_cc531`).

## 9. Integración con Spark SQL en los tres nodos

El catálogo queda disponible para los tres procesos de Spark con tres propiedades; no hace
falta copiar nada a los nodos, todo va por thrift al 9083:

```properties
spark.sql.catalogImplementation=hive
spark.hadoop.hive.metastore.uris=thrift://127.0.1.11:9083
spark.sql.warehouse.dir=hdfs://127.0.1.11:9000/user/hive/warehouse
```

- `hive.metastore.uris` es la única pieza que comparten los tres nodos: apunta al servicio de
  este documento, que escucha en `0.0.0.0:9083` y por eso responde igual en `127.0.0.1` y en
  `127.0.1.11` (ambas direcciones verificadas con `nc` en la evidencia).
- `spark.sql.warehouse.dir` sí es local al clúster: los Parquet de las tablas se escriben en
  HDFS, mientras que el catálogo (nombre, columnas, particiones, ubicación) vive en PostgreSQL.
  El metastore nunca lee los datos, solo guarda y sirve sus metadatos.
- El cliente de catálogo que Spark 3.5.8 trae embebido (2.3.9) está dentro del rango soportado
  por Spark y habla el mismo thrift que el servicio 3.1.3; `spark.sql.hive.metastore.version=3.1.3`
  solo sería necesario para forzar el cliente exacto (implica descargar esos jars de Maven).

Así, `CREATE DATABASE`, `CREATE TABLE` y `SHOW DATABASES` ejecutados desde cualquier nodo
modifican el mismo catálogo, y lo que crea `master` lo ve `slave1` en la consulta siguiente.

## 10. Trampas encontradas

1. **La versión de Hive la decide el cliente, no solo el JDK.** Hive 4.0.1 y 3.1.3 arrancan
   ambos en Java 11, pero Spark 3.5.8 solo conoce metastores hasta 3.1.3; Hive 4 exige Spark 4.
   Con 4.0.1 el catálogo quedaría inservible para los tres nodos.
2. **El driver JDBC no viene incluido.** Hay que copiar `postgresql-42.7.4.jar` a
   `apache-hive-3.1.3-bin/lib/`; si falta, `schematool` falla antes de tocar la base.
3. **Esquema duplicado / carreras de arranque.** Con `datanucleus.autoCreateSchema=true` el ORM
   crea tablas incompletas y `schematool -initSchema` choca después con
   `relation already exists`. Se fija `autoCreateAll=false` y todo el DDL lo hace `schematool`.
   `init` es idempotente porque consulta `-info` antes de inicializar.
4. **Un esquema de otra versión no se reutiliza.** El esquema 4.0.0 que dejó la prueba de 4.0.1
   hizo fallar la inicialización con 3.1.3; hubo que borrar la base (`DROP DATABASE metastore`)
   y recrearla. `hms.sh init` detecta el fallo y muestra el comando exacto para hacerlo.
5. **Los `.deb` de PostgreSQL no son reubicables a mano.** Hay que conservar `usr/` y exponer
   `bin`, `lib`, `share`, `include` como symlinks; si no, `initdb` no encuentra `postgres.bki`.
6. **El 5432 ya puede estar ocupado.** La instancia del examen usa 5433 y solo escucha en
   loopback; el metastore es su único cliente.
7. **9083 no es SQL.** `jdbc:hive2://127.0.0.1:9083` no conecta nunca: 9083 habla thrift de
   catálogo (el SQL de HiveServer2 es el 10000). Por eso la verificación usa
   `HiveMetaStoreClient` y no beeline.
8. **Bind del thrift.** Si se fija `metastore.thrift.bind.host=127.0.0.1`, los nodos que usan
   `127.0.1.11` no alcanzan el servicio. Se deja `0.0.0.0` para que el mismo proceso sirva a los
   tres nodos lógicos.
9. **Java 11: `--add-opens`.** El metastore se lanza con `--add-opens java.base/java.lang=…`
   (y `java.util`, `java.io`, `java.net`, `java.nio`, `java.lang.reflect`, `sun.nio.ch`,
   `java.sql`) vía `HADOOP_OPTS`; es el conjunto que exige Hadoop 3.3.6 en Java 11. En esta
   máquina el metastore 3.1.3 también arranca sin ellos, pero se mantienen porque el cliente
   Hadoop/Spark del clúster sí los necesita.
10. **`SLF4J: Class path contains multiple SLF4J bindings`** aparece en todos los logs: Hive
    trae `log4j-slf4j-impl` y Hadoop 3.3.6 trae `slf4j-reload4j`. Es un aviso, no un error; gana
    el binding de Hive.
11. **La API cambia entre versiones.** `getMetaConf` acepta en Hive 4 claves que en 3.1.3
    responden `MetaException(message:Invalid configuration key …)`, y las firmas
    (`getAllDatabases()` devuelve `List<String>`) no coinciden con la mayoría de ejemplos
    publicados. El cliente de verificación se compiló contra los jars realmente instalados.
12. **El log por defecto se va a `/tmp`.** Sin `-Dhive.log.dir`, log4j escribe en
    `/tmp/$USER/hive.log` y los diagnósticos se pierden al reiniciar. `hms.sh` lo redirige a
    `hive/logs/hive.log`, dentro del repositorio.
