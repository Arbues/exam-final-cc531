#!/usr/bin/env bash
# =============================================================================
# hms_nodo1.sh — SEGUNDO Hive Metastore (Hive 3.1.3) para el NODO ÚNICO
#               Examen final CC531 (UNI). Sin root, sin Docker, sin systemd.
#
# Comparte los binarios de Hive y la instancia PostgreSQL user-space de
# hive/bin/hms.sh (hive/pgsql, 127.0.0.1:5433), pero con:
#   - OTRA base de datos del metastore: metastore_nodo1 (catálogo independiente)
#   - OTRA configuración (hive/conf_nodo1/hive-site.xml), para no tocar la del
#     metastore del clúster
#   - OTRO socket de escucha: 0.0.0.0:9084, publicado como thrift://nodo1:9084
#
# POR QUÉ 9084 Y NO 9083: Hive 3.1.3 no tiene la propiedad
# metastore.thrift.bind.host (se añadió en 4.x); HiveMetaStore.startMetaStore
# ata el socket con SecurityUtils.getServerSocket("0.0.0.0", port) de forma
# fija cuando no hay Kerberos. Y Linux no permite atar 127.0.2.11:9083 con otro
# proceso ya escuchando en 0.0.0.0:9083 (el metastore del clúster): da
# "BindException: Address already in use". Por eso el nodo único usa 9084.
#
#   hms_nodo1.sh init    crea la base metastore_nodo1, escribe hive-site.xml y
#                        crea el esquema con schematool (idempotente).
#   hms_nodo1.sh start   arranca el metastore de nodo1 (PostgreSQL ya lo
#                        gestiona hms.sh; solo se comprueba que esté arriba).
#   hms_nodo1.sh stop    detiene SOLO el metastore de nodo1 (no toca PostgreSQL
#                        ni el metastore del clúster).
#   hms_nodo1.sh status  estado de la base, del puerto y del proceso.
#   hms_nodo1.sh verify  verificación real; escribe la evidencia en
#                        evidencias/salidas/21_metastore_nodo1.txt
# =============================================================================
set -euo pipefail

EXAM_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HIVE_DIR="$EXAM_DIR/hive"
DESCARGAS="${EXAM_DESCARGAS:-$EXAM_DIR/.descargas}"
LOGS="$HIVE_DIR/logs/nodo1"
EVIDENCIAS="$EXAM_DIR/evidencias/salidas"

HIVE_VERSION="3.1.3"
HIVE_HOME="$HIVE_DIR/apache-hive-${HIVE_VERSION}-bin"
CONF_NODO1="$HIVE_DIR/conf_nodo1"

PGSQL_DIR="$HIVE_DIR/pgsql"
PGPORT=5433
PGUSER="hive"
PGDB="metastore_nodo1"

# Endpoint del metastore del nodo único. El cliente (Spark del nodo1) lo usa
# como thrift://nodo1:9084 (= 127.0.2.11:9084 dentro del /etc/hosts del nodo).
HMS_BIND="127.0.2.11"
HMS_PORT=9084
HMS_LOG="$LOGS/metastore_nodo1.log"
HMS_PID="$LOGS/metastore_nodo1.pid"
HMS_MARCA="-Dmm.hms=nodo1"          # marca en la línea de comandos del proceso
# el metastore corre fuera del namespace del nodo único y no resuelve el
# hostname 'nodo1': se usa la IP del NameNode, igual que hace el ELT del clúster
WAREHOUSE_URI="hdfs://127.0.2.11:9000/user/hive/warehouse"

export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-amd64"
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

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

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
  mkdir -p "$LOGS" "$EVIDENCIAS"
  [[ -x "$JAVA_HOME/bin/java" ]] || die "no existe JAVA_HOME=$JAVA_HOME"
  [[ -x "$HIVE_HOME/bin/schematool" ]] || die "no existe el Hive de hms.sh ($HIVE_HOME); ejecuta hive/bin/hms.sh init"
  HADOOP_HOME="$(detectar_hadoop)" || die "no se encontró HADOOP_HOME (3.x); exporta HADOOP_HOME"
  export HADOOP_HOME
  export PATH="$HADOOP_HOME/bin:$JAVA_HOME/bin:$PATH"
  export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
  export HIVE_CONF_DIR="$CONF_NODO1"
  export HADOOP_OPTS="$JAVA11_OPENS $HMS_MARCA"
  export HADOOP_CLIENT_OPTS="-Xmx1024m -Dhive.log.dir=$LOGS"
}

pg_arrancada() { "$PGSQL_DIR/bin/pg_isready" -h 127.0.0.1 -p "$PGPORT" -q; }

crear_base() {
  pg_arrancada || die "PostgreSQL no escucha en 127.0.0.1:$PGPORT (arráncalo con hive/bin/hms.sh start)"
  if ! "$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d postgres -Atc \
       "SELECT 1 FROM pg_database WHERE datname='$PGDB'" | grep -qx 1; then
    "$PGSQL_DIR/bin/createdb" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -O "$PGUSER" \
       -E UTF8 "$PGDB"
    log "base '$PGDB' creada en PostgreSQL (misma instancia que 'metastore')"
  else
    log "base '$PGDB' ya existe"
  fi
}

escribir_hive_site() {
  mkdir -p "$CONF_NODO1"
  cat > "$CONF_NODO1/hive-site.xml" <<EOF
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<!-- Generado por hive/bin/hms_nodo1.sh — metastore del NODO ÚNICO (nodo1).
     Misma instancia PostgreSQL que el clúster, base 'metastore_nodo1'. -->
<configuration>
  <!-- 1. conexión JDO al PostgreSQL compartido, base propia del nodo1 -->
  <property><name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:postgresql://127.0.0.1:$PGPORT/$PGDB</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name>
    <value>org.postgresql.Driver</value></property>
  <property><name>javax.jdo.option.ConnectionUserName</name>
    <value>$PGUSER</value></property>
  <property><name>javax.jdo.option.ConnectionPassword</name>
    <value>$PGUSER</value></property>

  <!-- 2. el esquema lo crea schematool -->
  <property><name>datanucleus.schema.autoCreateAll</name><value>false</value></property>
  <property><name>metastore.schema.verification</name><value>true</value></property>
  <property><name>metastore.schema.verification.record.version</name><value>false</value></property>

  <!-- 3. thrift: puerto propio (9083 lo ocupa el metastore del clúster; Hive
          3.1.3 no permite fijar la IP de escucha) -->
  <property><name>hive.metastore.uris</name><value>thrift://$HMS_BIND:$HMS_PORT</value></property>
  <property><name>hive.metastore.port</name><value>$HMS_PORT</value></property>
  <property><name>metastore.thrift.port</name><value>$HMS_PORT</value></property>

  <!-- 4. warehouse: HDFS del propio nodo único -->
  <property><name>metastore.warehouse.dir</name><value>$WAREHOUSE_URI</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>$WAREHOUSE_URI</value></property>
  <property><name>metastore.catalog.default</name><value>hive</value></property>

  <!-- 5. servicio -->
  <property><name>hive.metastore.event.db.notification.api.auth</name><value>false</value></property>
  <property><name>hive.metastore.server.min.threads</name><value>10</value></property>
  <property><name>hive.metastore.server.max.threads</name><value>200</value></property>
</configuration>
EOF
}

esquema_iniciado() { ( cd "$HIVE_HOME" && "./bin/schematool" -dbType postgres -info ) >"$LOGS/schematool-info.log" 2>&1; }

init_esquema() {
  if esquema_iniciado; then
    log "esquema del metastore de nodo1 ya inicializado"
  else
    log "inicializando esquema del metastore en PostgreSQL ($PGDB@$PGPORT)"
    ( cd "$HIVE_HOME" && "./bin/schematool" -dbType postgres -initSchema ) \
        >"$LOGS/schematool-init.log" 2>&1 \
        || { tail -40 "$LOGS/schematool-init.log"; die "schematool -initSchema falló para $PGDB"; }
    esquema_iniciado || die "el esquema de $PGDB no quedó inicializado"
  fi
}

# ss muestra el bind comodín como '*:puerto' o '[::]:puerto'
hms_arrancado() {
  ss -lntH 2>/dev/null | awk '{print $4}' \
    | grep -qxE "(0\.0\.0\.0|\*|\[::\]):$HMS_PORT"
}

hms_start() {
  if hms_arrancado; then log "el metastore de nodo1 ya escucha en :$HMS_PORT"; return 0; fi
  pg_arrancada || die "PostgreSQL detenido: arranca primero hive/bin/hms.sh start"
  crear_base; escribir_hive_site; init_esquema
  export HIVE_LOG_DIR="$LOGS"
  : > "$HMS_LOG"
  # setsid + nohup: sobrevive al cierre de la sesión (no hay systemd).
  # -p 9084: puerto thrift del nodo único. $HMS_MARCA (-Dmm.hms=nodo1)
  # identifica el proceso en pgrep sin confundirlo con el del clúster.
  setsid nohup "$HIVE_HOME/bin/hive" --service metastore -p "$HMS_PORT" \
      >"$HMS_LOG" 2>&1 < /dev/null &
  echo $! > "$HMS_PID"
  for _ in $(seq 1 60); do
    if hms_arrancado; then
      log "Hive Metastore de nodo1 escuchando en :$HMS_PORT (pid $(cat "$HMS_PID"))"
      return 0
    fi
    sleep 2
  done
  tail -40 "$HMS_LOG"; die "el metastore de nodo1 no abrió el puerto $HMS_PORT"
}

hms_stop() {
  local pids=""
  [[ -s "$HMS_PID" ]] && pids="$(cat "$HMS_PID")"
  pids="$pids $(pgrep -f 'mm.hms=nodo1' || true)"
  pids="$(echo "$pids" | tr ' ' '\n' | sort -u | grep -E '^[0-9]+$' || true)"
  if [[ -n "$pids" ]]; then
    kill $pids 2>/dev/null || true
    for _ in $(seq 1 20); do hms_arrancado || break; sleep 1; done
    hms_arrancado && kill -9 $pids 2>/dev/null || true
    log "metastore de nodo1 detenido (el del clúster y PostgreSQL siguen arriba)"
  else
    log "el metastore de nodo1 no estaba corriendo"
  fi
  rm -f "$HMS_PID"
}

verificar() {
  local out="$EVIDENCIAS/21_metastore_nodo1.txt"
  preparar_entorno
  hms_arrancado || die "el metastore de nodo1 no escucha en :$HMS_PORT; ejecuta '$0 start'"
  {
    echo "=============================================================="
    echo " HIVE METASTORE DEL NODO ÚNICO (nodo1) — examen final CC531"
    echo " host: $(hostname)   fecha: $(date -Is)"
    echo "=============================================================="
    echo
    echo "--- 1. configuración ---------------------------------------------"
    echo "HIVE_CONF_DIR : $CONF_NODO1/hive-site.xml"
    echo "base metastore: $PGDB @ 127.0.0.1:$PGPORT (instancia compartida con el clúster)"
    echo "thrift        : 0.0.0.0:$HMS_PORT   (publicado como thrift://nodo1:$HMS_PORT)"
    echo "warehouse     : $WAREHOUSE_URI"
    echo
    echo "--- 2. dos metastores independientes escuchando -------------------"
    ss -lntp 2>/dev/null | grep -E ':(9083|9084) ' || true
    echo
    echo "--- 3. procesos metastore (nodo1 y clúster) -----------------------"
    pgrep -af 'org.apache.hadoop.hive.metastore.HiveMetaStore' | sed 's/ -cp .*//' | cut -c1-150
    echo
    echo "--- 4. esquema en PostgreSQL (schematool -info, base $PGDB) -------"
    cat "$LOGS/schematool-info.log"
    echo
    echo "--- 5. bases de datos del catálogo de nodo1 (tabla DBS) ----------"
    "$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d "$PGDB" -c \
      'SELECT "DB_ID","NAME","DB_LOCATION_URI" FROM "DBS" ORDER BY "DB_ID";'
    echo "tablas del esquema: $("$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d "$PGDB" -Atc \
      "select count(*) from information_schema.tables where table_schema='public'")"
    echo
    echo "--- 6. aislamiento: catálogo del clúster (base metastore) --------"
    "$PGSQL_DIR/bin/psql" -h 127.0.0.1 -p "$PGPORT" -U "$PGUSER" -d metastore -Atc \
      'SELECT "NAME" FROM "DBS" ORDER BY "NAME";' | sed 's/^/  cluster: /'
    echo
    echo "RESULTADO: dos metastores independientes sobre la misma instancia PostgreSQL."
  } > "$out" 2>&1
  cat "$out"
}

case "${1:-}" in
  init)   preparar_entorno; crear_base; escribir_hive_site; init_esquema; log "init completo" ;;
  start)  preparar_entorno; hms_start ;;
  stop)   preparar_entorno; hms_stop ;;
  status) preparar_entorno
          pg_arrancada && echo "PostgreSQL   : arriba (127.0.0.1:$PGPORT)" || echo "PostgreSQL   : detenido"
          hms_arrancado && echo "Metastore n1 : escuchando :$HMS_PORT" || echo "Metastore n1 : detenido"
          ss -lnt 2>/dev/null | grep -E ':(9083|9084) ' || true
          if esquema_iniciado; then echo "Esquema      : inicializado en $PGDB"
          else echo "Esquema      : no inicializado (ejecuta: $0 init)"; fi ;;
  verify) preparar_entorno; verificar ;;
  *) echo "uso: $0 {init|start|stop|status|verify}"; exit 1 ;;
esac
