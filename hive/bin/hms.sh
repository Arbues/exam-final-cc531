#!/usr/bin/env bash
# =============================================================================
# hms.sh — Hive Metastore (Hive 4.0.1) + PostgreSQL 16.16 en modo usuario
#          Examen final CC531 (UNI). Sin root, sin Docker, sin systemd.
#
#   hms.sh init    prepara todo: PostgreSQL user-space, Hive, JDBC, hive-site.xml,
#                  esquema del metastore en la base 'metastore' (idempotente).
#   hms.sh start   arranca PostgreSQL (5433) y el Hive Metastore (thrift 9083).
#   hms.sh stop    detiene el metastore y luego PostgreSQL.
#   hms.sh status  estado de PostgreSQL, del puerto 9083 y del esquema.
#   hms.sh verify  ejecuta la verificación completa y escribe la evidencia en
#                  evidencias/salidas/hive_metastore_verificacion.txt
#
# Puertos: PostgreSQL 5433 (NO 5432, reservado al PostgreSQL del sistema),
#          Hive Metastore 9083 (thrift). Warehouse en data/warehouse.
# =============================================================================
set -euo pipefail

EXAM_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HIVE_DIR="$EXAM_DIR/hive"
DESCARGAS="${EXAM_DESCARGAS:-$EXAM_DIR/.descargas}"
LOGS="$HIVE_DIR/logs"
EVIDENCIAS="$EXAM_DIR/evidencias/salidas"
DOCS="$EXAM_DIR/docs"

# --- versiones fijadas -------------------------------------------------------
PG_VERSION="16.16-1.pgdg26.04+1"
PG_DEB="postgresql-16_${PG_VERSION}_amd64.deb"
PG_DEB_CLI="postgresql-client-16_${PG_VERSION}_amd64.deb"
PG_URL_BASE="https://apt.postgresql.org/pub/repos/apt/pool/main/p/postgresql-16"
JDBC_JAR="postgresql-42.7.4.jar"
JDBC_URL="https://jdbc.postgresql.org/download/${JDBC_JAR}"
# Hive 3.1.3 (esquema 3.1.0): Spark 3.5.x solo admite metastores 0.12.0-2.3.9 y
# 3.0.0-3.1.3 (spark.sql.hive.metastore.version). Hive 4.0.1 tambien arranca en
# Java 11 (probado), pero Spark 3.5.8 no lo soporta como cliente: el catalogo
# debe ser 3.1.3 para que los 3 nodos de Spark SQL lo usen.
HIVE_VERSION="3.1.3"
HIVE_TGZ="apache-hive-${HIVE_VERSION}-bin.tar.gz"
HIVE_URL="https://archive.apache.org/dist/hive/hive-${HIVE_VERSION}/${HIVE_TGZ}"

PGSQL_DIR="$HIVE_DIR/pgsql"
PGDATA="$HIVE_DIR/pgdata"
PGPORT=5433
PGUSER="hive"
PGDB="metastore"
PG_LOG="$LOGS/postgres.log"

HIVE_HOME="$HIVE_DIR/apache-hive-${HIVE_VERSION}-bin"
HMS_PORT=9083
HMS_LOG="$LOGS/metastore.log"
HMS_PID="$LOGS/metastore.pid"
WAREHOUSE="$EXAM_DIR/data/warehouse"

export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-amd64"
# Java 11 encapsula los paquetes internos: Hadoop/Hive (Guava, Thrift, DataNucleus)
# necesitan abrirlos por reflexión. Sin esto el metastore muere con
# java.lang.reflect.InaccessibleObjectException / IllegalAccessError.
JAVA11_OPENS="--add-opens java.base/java.lang=ALL-UNNAMED \
--add-opens java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens java.base/java.util=ALL-UNNAMED \
--add-opens java.base/java.util.concurrent=ALL-UNNAMED \
--add-opens java.base/java.io=ALL-UNNAMED \
--add-opens java.base/java.net=ALL-UNNAMED \
--add-opens java.base/java.nio=ALL-UNNAMED \
--add-opens java.base/java.text=ALL-UNNAMED \
--add-opens java.base/java.time=ALL-UNNAMED \
--add-opens java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens java.sql/java.sql=ALL-UNNAMED"

log()  { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

# HADOOP_HOME: el clúster del examen usa .descargas/hadoop-3.3.6; se acepta
# cualquier otra instalación 3.x como respaldo (solo se leen jars y conf).
detectar_hadoop() {
  local c
  # Primero el Hadoop del proyecto (.descargas/hadoop-3.3.6). Un HADOOP_HOME
  # exportado en .bashrc (p. ej. ~/macrodatos/hadoop 3.3.0) trae un Guava
  # incompatible con Hive 3.1.3 y rompe schematool con NoSuchMethodError.
  for c in "$DESCARGAS/hadoop-3.3.6" "$EXAM_DIR/cluster/hadoop-3.3.6" \
           "$EXAM_DIR/cluster/hadoop" "${HADOOP_HOME:-}" \
           "/home/$USER/macrodatos/hadoop"; do
    if [[ -n "$c" && -x "$c/bin/hadoop" ]]; then echo "$c"; return 0; fi
  done
  return 1
}

preparar_entorno() {
  mkdir -p "$LOGS" "$EVIDENCIAS" "$DOCS" "$WAREHOUSE" "$PGSQL_DIR/run"
  [[ -x "$JAVA_HOME/bin/java" ]] || die "no existe JAVA_HOME=$JAVA_HOME"
  HADOOP_HOME="$(detectar_hadoop)" || die "no se encontró HADOOP_HOME (3.x); exporta HADOOP_HOME"
  export HADOOP_HOME
  export PATH="$HADOOP_HOME/bin:$JAVA_HOME/bin:$PATH"
  export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
  export HADOOP_CLIENT_OPTS="-Xmx1024m -Dhive.log.dir=$LOGS"
  export HADOOP_OPTS="$JAVA11_OPENS"
}

# ---------------------------------------------------------------------------
# 1. PostgreSQL user-space
# ---------------------------------------------------------------------------
bajar() { # url destino
  local url="$1" dst="$2"
  [[ -s "$dst" ]] && { log "ya existe $(basename "$dst")"; return 0; }
  log "descargando $(basename "$dst")"
  curl -fL --retry 3 --retry-delay 2 -o "$dst.part" "$url" || die "falló la descarga de $url"
  mv "$dst.part" "$dst"
}

instalar_pgsql() {
  mkdir -p "$DESCARGAS"
  if [[ ! -x "$PGSQL_DIR/bin/postgres" ]]; then
    bajar "$PG_URL_BASE/$PG_DEB"     "$DESCARGAS/$PG_DEB"
    bajar "$PG_URL_BASE/$PG_DEB_CLI" "$DESCARGAS/$PG_DEB_CLI"
    local tmp; tmp="$(mktemp -d)"
    dpkg -x "$DESCARGAS/$PG_DEB" "$tmp"
    dpkg -x "$DESCARGAS/$PG_DEB_CLI" "$tmp"
    # Los binarios Debian se reubican sustituyendo el prefijo /usr: hay que
    # conservar usr/ y exponer bin|lib|share como symlinks dentro de pgsql/.
    mkdir -p "$PGSQL_DIR/usr"
    cp -a "$tmp/usr/." "$PGSQL_DIR/usr/"
    ln -sfn usr/lib/postgresql/16/bin  "$PGSQL_DIR/bin"
    ln -sfn usr/share/postgresql/16    "$PGSQL_DIR/share"
    ln -sfn usr/include/postgresql     "$PGSQL_DIR/include"
    ln -sfn usr/lib                    "$PGSQL_DIR/lib"
    rm -rf "$tmp"
  fi
  if [[ ! -s "$PGDATA/PG_VERSION" ]]; then
    log "initdb en $PGDATA"
    "$PGSQL_DIR/bin/initdb" -D "$PGDATA" -U "$PGUSER" --encoding=UTF8 --locale=C \
        --auth-local=trust --auth-host=trust >"$LOGS/initdb.log" 2>&1 \
        || { tail -20 "$LOGS/initdb.log"; die "initdb falló"; }
    cat >> "$PGDATA/postgresql.conf" <<EOF

# --- examen CC531: instancia user-space del Hive Metastore ---
port = $PGPORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$PGSQL_DIR/run'
max_connections = 100
timezone = 'America/Lima'
log_timezone = 'America/Lima'
EOF
  fi
}

pg_arrancada() { "$PGSQL_DIR/bin/pg_isready" -h 127.0.0.1 -p "$PGPORT" -q; }

pg_start() {
  if pg_arrancada; then log "PostgreSQL ya escucha en 127.0.0.1:$PGPORT"; return 0; fi
  rm -f "$PGDATA/postmaster.pid"
  "$PGSQL_DIR/bin/pg_ctl" -D "$PGDATA" -l "$PG_LOG" -w -t 60 start >/dev/null \
    || { tail -30 "$PG_LOG"; die "PostgreSQL no arrancó"; }
  log "PostgreSQL arriba en 127.0.0.1:$PGPORT"
}

pg_stop() {
  if pg_arrancada; then
    "$PGSQL_DIR/bin/pg_ctl" -D "$PGDATA" -m fast -w stop >/dev/null && log "PostgreSQL detenido"
  else
    log "PostgreSQL ya estaba detenido"
  fi
}

crear_base() {
  if ! "$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d postgres -Atc \
       "SELECT 1 FROM pg_database WHERE datname='$PGDB'" | grep -qx 1; then
    "$PGSQL_DIR/bin/createdb" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -O "$PGUSER" \
       -E UTF8 "$PGDB"
    log "base '$PGDB' creada"
  fi
}

# ---------------------------------------------------------------------------
# 2-3. Hive + driver JDBC + hive-site.xml
# ---------------------------------------------------------------------------
instalar_hive() {
  if [[ ! -x "$HIVE_HOME/bin/schematool" ]]; then
    bajar "$HIVE_URL" "$DESCARGAS/$HIVE_TGZ"
    log "extrayendo $HIVE_TGZ"
    tar xzf "$DESCARGAS/$HIVE_TGZ" -C "$HIVE_DIR"
  fi
  # El driver JDBC de PostgreSQL no viene con Hive: se copia a lib/ para que
  # DataNucleus (JDO) lo encuentre al cargar el esquema.
  mkdir -p "$HIVE_HOME/lib"
  if [[ ! -s "$HIVE_HOME/lib/$JDBC_JAR" ]]; then
    bajar "$JDBC_URL" "$DESCARGAS/$JDBC_JAR"
    cp "$DESCARGAS/$JDBC_JAR" "$HIVE_HOME/lib/"
    log "driver $JDBC_JAR instalado en $HIVE_HOME/lib"
  fi
}

escribir_hive_site() {
  mkdir -p "$HIVE_HOME/conf"
  cat > "$HIVE_HOME/conf/hive-site.xml" <<EOF
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<!-- Generado por hive/bin/hms.sh — metastore único respaldado en PostgreSQL 16 -->
<configuration>
  <!-- 1. conexión JDO (DataNucleus) al PostgreSQL local del usuario -->
  <property><name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:postgresql://127.0.0.1:$PGPORT/$PGDB</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name>
    <value>org.postgresql.Driver</value></property>
  <property><name>javax.jdo.option.ConnectionUserName</name>
    <value>$PGUSER</value></property>
  <property><name>javax.jdo.option.ConnectionPassword</name>
    <value>$PGUSER</value></property>

  <!-- 2. el esquema lo crea schematool, no DataNucleus en caliente -->
  <property><name>datanucleus.schema.autoCreateAll</name><value>false</value></property>
  <property><name>metastore.schema.verification</name><value>true</value></property>
  <property><name>metastore.schema.verification.record.version</name><value>false</value></property>

  <!-- 3. servicio thrift del metastore (los 3 nodos apuntan aquí) -->
  <property><name>hive.metastore.uris</name><value>thrift://127.0.0.1:$HMS_PORT</value></property>
  <property><name>hive.metastore.port</name><value>$HMS_PORT</value></property>
  <property><name>metastore.thrift.port</name><value>$HMS_PORT</value></property>
  <!-- bind en todas las interfaces: 127.0.0.1 y la IP del nodo master 127.0.1.11 -->
  <property><name>metastore.thrift.bind.host</name><value>0.0.0.0</value></property>
  <property><name>hive.metastore.thrift.bind.host</name><value>0.0.0.0</value></property>

  <!-- 4. warehouse del catálogo (sistema de archivos compartido del host) -->
  <property><name>metastore.warehouse.dir</name><value>file://$WAREHOUSE</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>file://$WAREHOUSE</value></property>
  <property><name>metastore.catalog.default</name><value>hive</value></property>

  <!-- 5. catálogo: autorización de notificaciones desactivada en local -->
  <property><name>hive.metastore.event.db.notification.api.auth</name><value>false</value></property>
  <property><name>hive.metastore.server.min.threads</name><value>10</value></property>
  <property><name>hive.metastore.server.max.threads</name><value>200</value></property>
</configuration>
EOF
}

esquema_iniciado() {
  ( cd "$HIVE_HOME" && "./bin/schematool" -dbType postgres -info ) >"$LOGS/schematool-info.log" 2>&1
}

init_esquema() {
  if esquema_iniciado; then
    log "esquema del metastore ya inicializado (no se vuelve a crear)"
  else
    log "inicializando esquema del metastore en PostgreSQL ($PGDB@$PGPORT)"
    ( cd "$HIVE_HOME" && "./bin/schematool" -dbType postgres -initSchema ) \
        >"$LOGS/schematool-init.log" 2>&1 \
        || { tail -40 "$LOGS/schematool-init.log"
             die "schematool -initSchema falló. Si la base '$PGDB' ya tenía un esquema de OTRA versión de Hive, bórrala y repite:
       $PGSQL_DIR/bin/psql -h 127.0.0.1 -p $PGPORT -U $PGUSER -d postgres -c 'DROP DATABASE $PGDB'
       $PGSQL_DIR/bin/createdb -h 127.0.0.1 -p $PGPORT -U $PGUSER -O $PGUSER -E UTF8 $PGDB"; }
    esquema_iniciado || die "el esquema no quedó inicializado"
  fi
}

# ---------------------------------------------------------------------------
# 4. servicio metastore
# ---------------------------------------------------------------------------
hms_arrancado() { ss -lntH "sport = :$HMS_PORT" 2>/dev/null | grep -q .; }

hms_start() {
  if hms_arrancado; then log "el metastore ya escucha en :$HMS_PORT"; return 0; fi
  pg_start; crear_base; init_esquema
  export HIVE_CONF_DIR="$HIVE_HOME/conf"
  export HIVE_LOG_DIR="$LOGS"
  : > "$HMS_LOG"
  # setsid: el metastore sobrevive al cierre de la sesión de shell (no hay systemd)
  setsid nohup "$HIVE_HOME/bin/hive" --service metastore \
      >"$HMS_LOG" 2>&1 < /dev/null &
  echo $! > "$HMS_PID"
  for _ in $(seq 1 60); do
    if hms_arrancado; then log "Hive Metastore escuchando en 0.0.0.0:$HMS_PORT (pid $(cat "$HMS_PID"))"; return 0; fi
    sleep 2
  done
  tail -40 "$HMS_LOG"; die "el metastore no abrió el puerto $HMS_PORT"
}

hms_stop() {
  local pids=""
  [[ -s "$HMS_PID" ]] && pids="$(cat "$HMS_PID")"
  # también por patrón, por si el pid se perdió entre sesiones
  pids="$pids $(pgrep -f 'org.apache.hadoop.hive.metastore.HiveMetaStore' || true)"
  pids="$(echo "$pids" | tr ' ' '\n' | sort -u | grep -E '^[0-9]+$' || true)"
  if [[ -n "$pids" ]]; then
    kill $pids 2>/dev/null || true
    for _ in $(seq 1 20); do hms_arrancado || break; sleep 1; done
    hms_arrancado && kill -9 $pids 2>/dev/null || true
    log "metastore detenido"
  else
    log "el metastore no estaba corriendo"
  fi
  rm -f "$HMS_PID"
}

# ---------------------------------------------------------------------------
# 5. verificación real
# ---------------------------------------------------------------------------
verificar() {
  local out="$EVIDENCIAS/hive_metastore_verificacion.txt"
  local java_src="$HIVE_DIR/bin/ListMetastoreDbs.java"
  local java_cls="$HIVE_DIR/bin/classes"

  log "verificando metastore (salida en $out)"
  preparar_entorno
  hms_arrancado || die "el metastore no está escuchando en :$HMS_PORT; ejecuta 'hms.sh start'"

  # cliente thrift mínimo: HiveMetaStoreClient habla el mismo protocolo que el
  # servicio 9083 (getAllDatabases / createDatabase / dropDatabase).
  cat > "$java_src" <<'JAVA'
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;

public class ListMetastoreDbs {
  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    conf.set("hive.metastore.uris", args[0]);
    HiveMetaStoreClient cli = new HiveMetaStoreClient(conf);
    try {
      String demo = "examen_cc531";
      System.out.println("getAllDatabases() -> " + cli.getAllDatabases());
      if (cli.getAllDatabases().contains(demo)) {
        cli.dropDatabase(demo, true, true);
        System.out.println("dropDatabase('" + demo + "') OK  (ya existia, se recrea)");
      }
      cli.createDatabase(new Database(demo, "base logica de prueba del examen",
          "/home/arbues/macrodatos/exam_final/data/warehouse/" + demo, null));
      System.out.println("createDatabase('" + demo + "') OK");
      System.out.println("getAllDatabases() -> " + cli.getAllDatabases());
      System.out.println("getDatabase('" + demo + "').getLocationUri() -> "
          + cli.getDatabase(demo).getLocationUri());
      System.out.println("getAllTables('" + demo + "') -> "
          + cli.getAllTables(demo));
    } finally {
      cli.close();
    }
  }
}
JAVA
  mkdir -p "$java_cls"
  local cp="$HIVE_HOME/lib/*:$HADOOP_HOME/share/hadoop/common/*:$HADOOP_HOME/share/hadoop/common/lib/*"
  "$JAVA_HOME/bin/javac" -nowarn -cp "$cp" -d "$java_cls" "$java_src" >"$LOGS/javac.log" 2>&1 \
    || { tail -20 "$LOGS/javac.log"; die "no compiló el cliente thrift de verificación"; }

  {
    echo "=============================================================="
    echo " VERIFICACIÓN HIVE METASTORE — examen final CC531"
    echo " host: $(hostname)   fecha: $(date -Is)"
    echo " usuario: $(id -un) (sin root)   JAVA_HOME=$JAVA_HOME"
    echo "=============================================================="
    echo
    echo "--- 1. versiones --------------------------------------------------"
    "$JAVA_HOME/bin/java" -version 2>&1
    echo "PostgreSQL: $("$PGSQL_DIR/bin/postgres" --version)"
    echo "Hive:       ${HIVE_VERSION} (esquema 3.1.0) en $HIVE_HOME"
    echo "Hive jars:  $(ls "$HIVE_HOME/lib" | grep -c '\.jar$') jars en lib/"
    echo "JDBC:       $JDBC_JAR ($(stat -c %s "$HIVE_HOME/lib/$JDBC_JAR") bytes)"
    echo
    echo "--- 2. postgres escuchando en 5433 --------------------------------"
    "$PGSQL_DIR/bin/pg_isready" -h 127.0.0.1 -p "$PGPORT"
    ss -lntp 2>/dev/null | grep ":$PGPORT " || true
    echo
    echo "--- 3. proceso del metastore --------------------------------------"
    pgrep -af 'org.apache.hadoop.hive.metastore.HiveMetaStore' | cut -c1-160 || true
    echo
    echo "--- 4. puerto 9083 escuchando -------------------------------------"
    ss -lntp 2>/dev/null | grep ":$HMS_PORT " || true
    nc -z 127.0.0.1 "$HMS_PORT" && echo "nc -z 127.0.0.1 $HMS_PORT -> abierto" || echo "nc: cerrado"
    nc -z 127.0.1.11 "$HMS_PORT" && echo "nc -z 127.0.1.11 $HMS_PORT (IP del nodo master) -> abierto" \
        || echo "nc -z 127.0.1.11 $HMS_PORT -> cerrado (revisar metastore.thrift.bind.host)"
    echo
    echo "--- 5. esquema en PostgreSQL (schematool -info) -------------------"
    cat "$LOGS/schematool-info.log"
    echo
    echo "--- 6. tablas del esquema metastore en la base 'metastore' --------"
    "$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d "$PGDB" -c '\dt'
    echo "tablas: $("$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d "$PGDB" -Atc \
      "select count(*) from information_schema.tables where table_schema='public'")"
    echo "filas en DBS: $("$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d "$PGDB" -Atc \
      'select count(*) from "DBS"')"
    echo
    echo "--- 7. cliente thrift: bases de datos lógicas ---------------------"
    "$JAVA_HOME/bin/java" -cp "$java_cls:$cp" ListMetastoreDbs "thrift://127.0.0.1:$HMS_PORT"
    echo
    echo "--- 8. consulta directa a PostgreSQL (respaldo del catálogo) ------"
    "$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d "$PGDB" -c \
      'SELECT "NAME","DB_LOCATION_URI" FROM "DBS" ORDER BY "NAME";'
    echo
    echo "--- 9. cola del log del metastore (hive/logs/hive.log) ------------"
    grep -E 'HiveMetaStore|ObjectStore|HikariPool-1 - Start' "$LOGS/hive.log" | tail -6
    echo
    echo "RESULTADO: metastore operativo, catálogo persistido en PostgreSQL."
  } > "$out" 2>&1

  cat "$out"
}

case "${1:-}" in
  init)   preparar_entorno; instalar_pgsql; pg_start; crear_base; instalar_hive; \
          escribir_hive_site; init_esquema; log "init completo" ;;
  start)  preparar_entorno; hms_start ;;
  stop)   preparar_entorno; hms_stop; pg_stop ;;
  status) preparar_entorno
          pg_arrancada && echo "PostgreSQL  : arriba (127.0.0.1:$PGPORT)" || echo "PostgreSQL  : detenido"
          hms_arrancado && echo "Metastore   : escuchando :$HMS_PORT" || echo "Metastore   : detenido"
          if ! pg_arrancada; then echo "Esquema     : (PostgreSQL detenido, no consultable)"
          elif esquema_iniciado; then echo "Esquema     : inicializado en $PGDB"
          else echo "Esquema     : no inicializado (ejecuta: $0 init)"; fi ;;
  verify) preparar_entorno; verificar ;;
  *) echo "uso: $0 {init|start|stop|status|verify}"; exit 1 ;;
esac
