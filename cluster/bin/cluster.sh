#!/usr/bin/env bash
# Ciclo de vida del clúster Spark sobre HDFS (master + slave1 + slave2) y del
# nodo único de comparación (nodo1).
#   ./cluster.sh format [cluster|nodo1]
#   ./cluster.sh up     [cluster|nodo1|all]
#   ./cluster.sh down   [cluster|nodo1|all]
#   ./cluster.sh status
#   ./cluster.sh nodo <nodo> <cmd...>     ejecuta un comando dentro de ese nodo
#   ./cluster.sh ps <nodo>                procesos Java de ese nodo
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comun.sh"
require_binarios

# true si el host:puerto está escuchando (ss puede mostrarlo como [::ffff:ip]:puerto)
# puerto de transferencia del DataNode de cada nodo (ver generar-conf.sh)
puerto_dn() { case "$1" in slave2) echo 9886 ;; nodo1) echo 9966 ;; *) echo 9866 ;; esac; }

puerto_arriba() {
  local ip="${1//./\\.}" puerto="$2"
  # acepta el bind en la IP del nodo, en 0.0.0.0 y en [::] (ss muestra el IPv6 mapeado)
  ss -lnt 2>/dev/null | awk '{print $4}' \
    | grep -qE "^((\[::ffff:)?${ip}\]?|0\.0\.0\.0|\*|\[::\]):${puerto}$"
}

arranca_hdfs() {
  local nodo="$1" rol="$2"
  local ip; ip="$(nodo_ip "$nodo")"; ip="${ip:-$NU_IP}"
  case "$rol" in namenode) pp=9000 ;; secondarynamenode) pp=9868 ;; datanode) pp=$(puerto_dn "$nodo") ;; esac
  if puerto_arriba "$ip" "$pp"; then log "$rol de $nodo ya está arriba"; return 0; fi
  ( entorno_nodo "$nodo"
    case "$rol" in
      namenode)          en_nodo "$nodo" hdfs --daemon start namenode ;;
      secondarynamenode) en_nodo "$nodo" hdfs --daemon start secondarynamenode ;;
      datanode)          en_nodo "$nodo" hdfs --daemon start datanode ;;
    esac )
}

arranca_spark() {
  # el daemon se ata a la IP del nodo (no a la IP por defecto del host) para que
  # el master y los workers se anuncien con la dirección de su propio nodo
  local nodo="$1" rol="$2" uri="$3"
  local ip; ip="$(nodo_ip "$nodo" 2>/dev/null || echo "$NU_IP")"; ip="${ip:-$NU_IP}"
  case "$rol" in spark-master) pp=7077 ;; spark-worker) pp=7078 ;; esac
  if puerto_arriba "$ip" "$pp"; then log "$rol de $nodo ya está arriba"; return 0; fi
  ( entorno_nodo "$nodo"
    local wui; case "$nodo" in slave2) wui=8082 ;; nodo1) wui=8086 ;; *) wui=8081 ;; esac
    case "$rol" in
      spark-master) en_nodo "$nodo" "$SPARK_HOME/sbin/start-master.sh" \
                      --host "${NODE_IP:-$NU_IP}" --port 7077 --webui-port "$( [[ $nodo == nodo1 ]] && echo 8085 || echo 8080 )" ;;
      spark-worker) en_nodo "$nodo" "$SPARK_HOME/sbin/start-worker.sh" "$uri" \
                      --host "${NODE_IP:-$NU_IP}" --port 7078 --webui-port "$wui" ;;
    esac )
}

detiene() {
  local nodo="$1" rol="$2"
  ( entorno_nodo "$nodo"
    case "$rol" in
      namenode)          en_nodo "$nodo" hdfs --daemon stop namenode ;;
      secondarynamenode) en_nodo "$nodo" hdfs --daemon stop secondarynamenode ;;
      datanode)          en_nodo "$nodo" hdfs --daemon stop datanode ;;
      spark-master)      en_nodo "$nodo" "$SPARK_HOME/sbin/stop-master.sh" ;;
      spark-worker)      en_nodo "$nodo" "$SPARK_HOME/sbin/stop-worker.sh" ;;
    esac ) || true
}

# Cliente HDFS dentro del namespace de un nodo del clúster (resuelve master/slaveN)
hdfs_master() {
  ( entorno_nodo master; en_nodo master hdfs "$@" )
}

espera_safemode() {
  for _ in $(seq 1 40); do
    hdfs_master dfsadmin -safemode get 2>/dev/null | grep -q 'OFF' && return 0
    sleep 2
  done
  hdfs_master dfsadmin -safemode wait >/dev/null 2>&1 || true
}

prepara_hdfs() {
  hdfs_master dfs -mkdir -p /user/arbues /user/hive/warehouse /spark-logs /tmp/hive /datos /parquet >/dev/null 2>&1 || true
  hdfs_master dfs -chmod -R 777 /user /spark-logs /tmp /datos /parquet >/dev/null 2>&1 || true
}

# Borra pid files cuyo proceso ya no existe (o fue reutilizado por otro proceso
# tras un reinicio de WSL). Sin esto, hdfs/spark --daemon start se niega a
# arrancar porque el PID del pidfile viejo está vivo y pertenece a otro programa.
limpia_pids_viejos() {
  local nd="$1" f pid
  for f in "$nd"/pid/*.pid; do
    [[ -e "$f" ]] || continue
    pid="$(cat "$f" 2>/dev/null || true)"
    if [[ "$pid" =~ ^[0-9]+$ ]] && [[ -r "/proc/$pid/cmdline" ]] && tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -qF "$nd/"; then
      continue
    fi
    rm -f "$f"
  done
}

arriba_cluster() {
  limpia_pids_viejos "$(nodo_dir master)"
  limpia_pids_viejos "$(nodo_dir slave1)"
  limpia_pids_viejos "$(nodo_dir slave2)"
  arranca_hdfs master namenode
  sleep 4
  arranca_hdfs master secondarynamenode
  for n in slave1 slave2; do arranca_hdfs "$n" datanode; done
  espera_safemode
  prepara_hdfs
  arranca_spark master spark-master "$SPARK_MASTER_URI"
  sleep 3
  for n in slave1 slave2; do arranca_spark "$n" spark-worker "$SPARK_MASTER_URI"; done
  sleep 4
}

abajo_cluster() {
  for n in slave2 slave1; do detiene "$n" spark-worker; done
  detiene master spark-master
  for n in slave2 slave1; do detiene "$n" datanode; done
  detiene master secondarynamenode
  detiene master namenode
}

# entorno del nodo único (mismo binario, distinto conjunto de configuración)
entorno_nodo1() {
  export ND="$EXAM_DIR/nodo_unico"
  export NODE_NAME=nodo1
  export JAVA_HOME="$JAVA_HOME_CLUSTER"
  export HADOOP_HOME SPARK_HOME
  export HADOOP_CONF_DIR="$ND/conf/hadoop"
  export YARN_CONF_DIR="$ND/conf/hadoop"
  export HADOOP_LOG_DIR="$ND/logs/hadoop"
  export HADOOP_PID_DIR="$ND/pid"
  export HADOOP_IDENT_STRING=nodo1
  export HADOOP_TMP="$ND/tmp/hadoop"
  export SPARK_CONF_DIR="$ND/conf/spark"
  export SPARK_LOG_DIR="$ND/logs/spark"
  export SPARK_PID_DIR="$ND/pid"
  export SPARK_LOCAL_DIRS="$ND/tmp/spark"
  export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$JAVA_HOME/bin:$PATH"
  mkdir -p "$HADOOP_LOG_DIR" "$SPARK_LOG_DIR" "$SPARK_LOCAL_DIRS" "$HADOOP_TMP" "$ND/pid"
}

# Cliente HDFS dentro del namespace de nodo1 (allí resuelven nodo1 y master)
hdfs_nodo1() {
  ( entorno_nodo1; en_nodo nodo1 hdfs "$@" )
}

arriba_nodo1() {
  limpia_pids_viejos "$EXAM_DIR/nodo_unico"
  ( entorno_nodo1
    # cada en_nodo hace exec: debe ir en su propio subshell para que el
    # arranque continúe con el siguiente daemon
    if puerto_arriba "$NU_IP" 9000; then log "NameNode de nodo1 ya está arriba"
    else ( en_nodo nodo1 hdfs --daemon start namenode ); sleep 5; fi
    if puerto_arriba "$NU_IP" 9966; then log "DataNode de nodo1 ya está arriba"
    else ( en_nodo nodo1 hdfs --daemon start datanode ); sleep 3; fi
    for _ in $(seq 1 30); do
      hdfs_nodo1 dfsadmin -safemode get 2>/dev/null | grep -q OFF && break; sleep 2
    done
    hdfs_nodo1 dfsadmin -safemode wait >/dev/null 2>&1 || true
    hdfs_nodo1 dfs -mkdir -p /user/hive/warehouse /spark-logs /tmp/hive /datos /parquet >/dev/null 2>&1 || true
    hdfs_nodo1 dfs -chmod -R 777 /user /spark-logs /tmp /datos /parquet >/dev/null 2>&1 || true
    if ! puerto_arriba "$NU_IP" 7077; then
      ( en_nodo nodo1 "$SPARK_HOME/sbin/start-master.sh" --host "$NU_IP" --port 7077 --webui-port 8085 ); sleep 3
    fi
    if ! puerto_arriba "$NU_IP" 7078; then
      ( en_nodo nodo1 "$SPARK_HOME/sbin/start-worker.sh" "$NU_SPARK_URI" --host "$NU_IP" --port 7078 --webui-port 8086 ); sleep 4
    fi )
}

abajo_nodo1() {
  ( entorno_nodo1
    ( en_nodo nodo1 "$SPARK_HOME/sbin/stop-worker.sh" ) || true
    ( en_nodo nodo1 "$SPARK_HOME/sbin/stop-master.sh" ) || true
    ( en_nodo nodo1 hdfs --daemon stop datanode ) || true
    ( en_nodo nodo1 hdfs --daemon stop namenode ) || true )
}

estado() {
  printf '%-8s %-12s %-6s %-18s %s\n' NODO IP PUERTO DAEMON ESTADO
  while IFS='|' read -r nodo ip roles; do
    for rol in $roles; do
      case "$rol" in
        namenode)          puerto=9000; nombre=NameNode ;;
        secondarynamenode) puerto=9868; nombre=SecondaryNameNode ;;
        datanode)          puerto=$(puerto_dn "$nodo"); nombre=DataNode ;;
        spark-master)      puerto=7077; nombre=Spark-Master ;;
        spark-worker)      puerto=7078; nombre=Spark-Worker ;;
        *) continue ;;
      esac
      if puerto_arriba "$ip" "$puerto"; then est=UP; else est=DOWN; fi
      printf '%-8s %-12s %-6s %-18s %s\n' "$nodo" "$ip" "$puerto" "$nombre" "$est"
    done
  done <<< "$(printf '%s\n' "${NODOS[@]}")"

  for par in "9000 NameNode" "9966 DataNode" "7077 Spark-Master" "7078 Spark-Worker"; do
    set -- $par
    if puerto_arriba "$NU_IP" "$1"; then est=UP; else est=DOWN; fi
    printf '%-8s %-12s %-6s %-18s %s\n' "nodo1" "$NU_IP" "$1" "$2" "$est"
  done
  echo
  echo "daemons de este proyecto en el host:"
  pgrep -af 'proc_namenode|proc_datanode|proc_secondarynamenode|org.apache.spark.deploy' 2>/dev/null \
    | sed 's/ -cp .*//; s/ -D[a-z].*//' | cut -c1-95 || echo "  (ninguno)"
}

accion="${1:-status}"; shift || true
case "$accion" in
  format)
    objetivo="${1:-cluster}"
    if [[ "$objetivo" == "cluster" ]]; then
      ( entorno_nodo master
        rm -rf "$NODOS_DIR"/master/data/hdfs/name/* "$NODOS_DIR"/slave1/data/hdfs/data/* "$NODOS_DIR"/slave2/data/hdfs/data/*
        en_nodo master hdfs namenode -format -force -nonInteractive >/dev/null
        log "NameNode del clúster formateado ($NN_URI)" )
    else
      ( entorno_nodo1
        rm -rf "$EXAM_DIR"/nodo_unico/data/hdfs/name/* "$EXAM_DIR"/nodo_unico/data/hdfs/data/*
        en_nodo nodo1 hdfs namenode -format -force -nonInteractive >/dev/null
        log "NameNode del nodo único formateado ($NU_URI)" )
    fi
    ;;
  up)
    objetivo="${1:-cluster}"
    case "$objetivo" in
      cluster) arriba_cluster ;;
      nodo1)   arriba_nodo1 ;;
      all)     arriba_cluster; arriba_nodo1 ;;
      *) die "objetivo inválido: $objetivo" ;;
    esac
    log "arranque terminado ($objetivo)"; estado ;;
  down)
    objetivo="${1:-cluster}"
    case "$objetivo" in
      cluster) abajo_cluster ;;
      nodo1)   abajo_nodo1 ;;
      all)     abajo_cluster; abajo_nodo1 ;;
      *) die "objetivo inválido: $objetivo" ;;
    esac
    log "parada terminada ($objetivo)"
    ;;
  status) estado ;;
  nodo)
    nodo="$1"; shift
    if [[ "$nodo" == "nodo1" ]]; then
      ( entorno_nodo1; en_nodo nodo1 "$@" )
    else
      ( entorno_nodo "$nodo"; en_nodo "$nodo" "$@" )
    fi
    ;;
  ps)
    nodo="$1"
    nd="$( [[ "$nodo" == "nodo1" ]] && echo "$EXAM_DIR/nodo_unico" || nodo_dir "$nodo" )"
    echo "procesos del nodo $nodo ($nd):"
    pgrep -af "$nd" | grep -E 'proc_|spark' | cut -c1-130 || echo "  (ninguno)"
    ;;
  *) die "acción desconocida: $accion (format|up|down|status|nodo|ps)" ;;
esac
