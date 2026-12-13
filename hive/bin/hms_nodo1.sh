#!/usr/bin/env bash
# =============================================================================
# hms_nodo1.sh — SEGUNDO Hive Metastore (Hive 3.1.3) para el NODO ÚNICO
#               Examen final CC531 (UNI). Sin root, sin Docker, sin systemd.
#
# Comparte los binarios de Hive y la instancia PostgreSQL user-space de
# hive/bin/hms.sh (hive/pgsql, 127.0.0.1:5433), pero con:
#   - OTRA base de datos del metastore: metastore_nodo1
#   - OTRA configuración (hive/conf_nodo1/hive-site.xml), para no tocar la del
#     metastore del clúster
#   - OTRO socket de escucha: 127.0.2.11:9083 (el del clúster sigue en
#     0.0.0.0:9083; dos procesos no pueden atar la misma dirección:puerto)
#
# CÓMO se ata el thrift a 127.0.2.11: Hive 3.1.3 NO tiene la propiedad
# metastore.thrift.bind.host (llegó en Hive 4.x): HiveMetaStore.startMetaStore
# crea el socket con SecurityUtils.getServerSocket("0.0.0.0", port) de forma
# fija cuando no hay Kerberos. Por eso el JVM escucha en 9084 (0.0.0.0) y
# thrift_proxy.py publica 127.0.2.11:9083 -> 127.0.0.1:9084, dejando las dos
# escuchas independientes: 0.0.0.0:9083 (clúster) y 127.0.2.11:9083 (nodo1).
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
PGDATA="$HIVE_DIR/pgdata"
PGPORT=5433
PGUSER="hive"
PGDB="metastore_nodo1"

# endpoint publicado del thrift de nodo1 (IP del nodo único, no 0.0.0.0)
HMS_BIND="127.0.2.11"
HMS_PORT=9083
# puerto real del JVM del metastore (Hive 3.1.3 ata 0.0.0.0 y 9083 ya está
# ocupado por el metastore del clúster; el proxy publica 9083 en 127.0.2.11)
HMS_PORT_JVM=9084
HMS_LOG="$LOGS/metastore_nodo1.log"
HMS_PID="$LOGS/metastore_nodo1.pid"
PROXY_LOG="$LOGS/thrift_proxy.log"
PROXY_PID="$LOGS/thrift_proxy.pid"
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
  for c in "${HADOOP_HOME:-}" "$DESCARGAS/hadoop-3.3.6" "$EXAM_DIR/cluster/hadoop-3.3.6" \
           "$EXAM_DIR/cluster/hadoop" "/home/$USER/macrodatos/hadoop"; do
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

  <!-- 3. thrift atado SOLO a la IP del nodo único: 0.0.0.0:9083 ya está
          ocupado por el metastore del clúster -->
  <!-- el JVM del metastore escucha en el puerto interno 9084; el endpoint
       publicado a los clientes es 127.0.2.11:9083 (thrift_proxy.py) -->
  <property><name>hive.metastore.uris</name><value>thrift://$HMS_BIND:$HMS_PORT</value></property>
  <property><name>hive.metastore.port</name><value>$HMS_PORT_JVM</value></property>
  <property><name>metastore.thrift.port</name><value>$HMS_PORT_JVM</value></property>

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

# ss muestra el bind comodín como '*:puerto' o '[::]:puerto' y el de una IP
# concreta como 'ip:puerto'
# el JVM del metastore ata comodín (Hive 3.1.3 lo fuerza): vale cualquier variante
jvm_arrancado() {
  ss -lntH 2>/dev/null | awk '{print $4}' \
    | grep -qxE "(0\.0\.0\.0|\*|\[::\]):$HMS_PORT_JVM"
}

# el proxy debe estar EXACTAMENTE en 127.0.2.11:9083 (no vale el comodín: ese
# es el metastore del clúster)
proxy_arrancado() {
  ss -lntH 2>/dev/null | awk '{print $4}' | grep -qx "127\.0\.2\.11:$HMS_PORT"
}

hms_arrancado() { jvm_arrancado && proxy_arrancado; }

proxy_start() {
  if proxy_arrancado; then log "el proxy ya publica $HMS_BIND:$HMS_PORT"; return 0; fi
  setsid nohup python3 "$HIVE_DIR/bin/thrift_proxy.py" "$HMS_BIND" "$HMS_PORT" \
      127.0.0.1 "$HMS_PORT_JVM" >>"$PROXY_LOG" 2>&1 < /dev/null &
  echo $! > "$PROXY_PID"
  for _ in $(seq 1 20); do
    if proxy_arrancado; then log "proxy thrift publicando $HMS_BIND:$HMS_PORT -> 127.0.0.1:$HMS_PORT_JVM"; return 0; fi
    sleep 1
  done
  tail -20 "$PROXY_LOG"; die "el proxy no abrió $HMS_BIND:$HMS_PORT"
}

jvm_start() {
  if jvm_arrancado; then log "el JVM del metastore de nodo1 ya escucha en :$HMS_PORT_JVM"; return 0; fi
  export HIVE_LOG_DIR="$LOGS"
  : > "$HMS_LOG"
  # setsid + nohup: sobrevive al cierre de la sesión (no hay systemd).
  # -p 9084: puerto thrift interno. Hive 3.1.3 ata 0.0.0.0 de forma fija.
  # $HMS_MARCA (-Dmm.hms=nodo1) identifica el proceso en pgrep.
  setsid nohup "$HIVE_HOME/bin/hive" --service metastore -p "$HMS_PORT_JVM" \
      >"$HMS_LOG" 2>&1 < /dev/null &
  echo $! > "$HMS_PID"
  for _ in $(seq 1 60); do
    if jvm_arrancado; then log "JVM del metastore de nodo1 escuchando en :$HMS_PORT_JVM (pid $(cat "$HMS_PID"))"; return 0; fi
    sleep 2
  done
  tail -40 "$HMS_LOG"; die "el JVM del metastore de nodo1 no abrió el puerto $HMS_PORT_JVM"
}

hms_start() {
  pg_arrancada || die "PostgreSQL detenido: arranca primero hive/bin/hms.sh start"
  crear_base; escribir_hive_site; init_esquema
  jvm_start
  proxy_start
  log "Hive Metastore de nodo1 disponible en thrift://$HMS_BIND:$HMS_PORT"
}

hms_stop() {
  local pids=""
  [[ -s "$PROXY_PID" ]] && pids="$pids $(cat "$PROXY_PID")"
  pids="$pids $(pgrep -f 'thrift_proxy.py 127.0.2.11' || true)"
  [[ -s "$HMS_PID" ]] && pids="$pids $(cat "$HMS_PID")"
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
  rm -f "$HMS_PID" "$PROXY_PID"
}

verificar() {
  local out="$EVIDENCIAS/21_metastore_nodo1.txt"
  preparar_entorno
  hms_arrancado || die "el metastore de nodo1 no escucha en $HMS_BIND:$HMS_PORT; ejecuta '$0 start'"
  {
    echo "=============================================================="
    echo " HIVE METASTORE DEL NODO ÚNICO (nodo1) — examen final CC531"
    echo " host: $(hostname)   fecha: $(date -Is)"
    echo "=============================================================="
    echo
    echo "--- 1. configuración ---------------------------------------------"
    echo "HIVE_CONF_DIR : $CONF_NODO1/hive-site.xml"
    echo "base metastore: $PGDB @ 127.0.0.1:$PGPORT (instancia compartida con el clúster)"
    echo "thrift        : $HMS_BIND:$HMS_PORT  (JVM en :$HMS_PORT_JVM + proxy TCP)"
    echo "warehouse     : $WAREHOUSE_URI"
    echo
    echo "--- 2. las dos escuchas en 9083 (clúster + nodo1) ----------------"
    ss -lntp 2>/dev/null | grep -E ':(9083|9084) ' || true
    echo
    echo "--- 3. procesos metastore (JVM, proxy y referencia del clúster) ---"
    pgrep -af 'org.apache.hadoop.hive.metastore.HiveMetaStore' | sed 's/ -cp .*//' | cut -c1-150
    echo "--- proxy -------------------------------------------------------"
    pgrep -af 'thrift_proxy.py' | cut -c1-150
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
          jvm_arrancado && echo "Metastore n1 : JVM escuchando :$HMS_PORT_JVM" || echo "Metastore n1 : JVM detenido"
          proxy_arrancado && echo "Proxy thrift : $HMS_BIND:$HMS_PORT" || echo "Proxy thrift : detenido"
          ss -lnt 2>/dev/null | grep -E ':(9083|9084) ' || true
          if esquema_iniciado; then echo "Esquema      : inicializado en $PGDB"
          else echo "Esquema      : no inicializado (ejecuta: $0 init)"; fi ;;
  verify) preparar_entorno; verificar ;;
  *) echo "uso: $0 {init|start|stop|status|verify}"; exit 1 ;;
esac
