#!/usr/bin/env bash
# Variables y utilidades comunes del clúster Spark sobre HDFS del examen final.
#
# Cada uno de los 3 nodos corre en un namespace de UTS (hostname propio), de
# MONTAGE y con su propio /etc/hosts (bind-mount), sobre interfaces de loopback
# 127.0.1.x y con directorios de datos/conf/logs/pid independientes: máquinas
# virtuales ligeras sobre el hipervisor de WSL2, sin root y sin Docker.
set -euo pipefail

EXAM_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_DIR="$EXAM_DIR/cluster"
NODOS_DIR="$CLUSTER_DIR/nodos"
DESCARGAS="${EXAM_DESCARGAS:-$EXAM_DIR/.descargas}"

HADOOP_HOME="${HADOOP_HOME_CLUSTER:-$DESCARGAS/hadoop-3.3.6}"
SPARK_HOME="${SPARK_HOME_CLUSTER:-$DESCARGAS/spark-3.5.8-bin-hadoop3}"
JAVA_HOME_CLUSTER="${JAVA_HOME_CLUSTER:-/usr/lib/jvm/java-11-openjdk-amd64}"

# --- tabla de nodos -----------------------------------------------------------
# nodo | ip | roles
NODOS=(
  "master|127.0.1.11|namenode secondarynamenode spark-master hive-metastore"
  "slave1|127.0.1.12|datanode spark-worker"
  "slave2|127.0.1.13|datanode spark-worker"
)
MASTER_IP="127.0.1.11"
NN_URI="hdfs://master:9000"
SPARK_MASTER_URI="spark://master:7077"
HMS_URI="thrift://master:9083"

# nodo único de comparación
NU_IP="127.0.2.11"
NU_URI="hdfs://nodo1:9000"
NU_SPARK_URI="spark://nodo1:7077"
NU_HMS_URI="thrift://nodo1:9084"   # 9083 lo ocupa el metastore del clúster (Hive 3.1.3 ata 0.0.0.0)

# --- utilidades ---------------------------------------------------------------
nodo_ip()  { local n="$1"; for f in "${NODOS[@]}"; do IFS='|' read -r nn ip _ <<<"$f"; [[ "$nn" == "$n" ]] && { echo "$ip"; return 0; }; done; return 1; }
nodo_roles() { local n="$1"; for f in "${NODOS[@]}"; do IFS='|' read -r nn _ r <<<"$f"; [[ "$nn" == "$n" ]] && { echo "$r"; return 0; }; done; return 1; }
nodo_dir() { echo "$NODOS_DIR/$1"; }
todos() { for f in "${NODOS[@]}"; do IFS='|' read -r nn _ _ <<<"$f"; echo "$nn"; done; }

log()  { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

require_binarios() {
  [[ -d "$HADOOP_HOME" ]] || die "no existe HADOOP_HOME=$HADOOP_HOME"
  [[ -d "$SPARK_HOME"  ]] || die "no existe SPARK_HOME=$SPARK_HOME"
  [[ -x "$JAVA_HOME_CLUSTER/bin/java" ]] || die "no existe JAVA_HOME=$JAVA_HOME_CLUSTER"
}

# entorno de un nodo concreto (se exporta en el proceso del daemon)
entorno_nodo() {
  local nodo="$1"
  export NODE_NAME="$nodo"
  export NODE_IP="$(nodo_ip "$nodo")"
  export ND="$(nodo_dir "$nodo")"
  export JAVA_HOME="$JAVA_HOME_CLUSTER"
  export HADOOP_HOME
  export HADOOP_CONF_DIR="$ND/conf/hadoop"
  export YARN_CONF_DIR="$ND/conf/hadoop"
  export HADOOP_LOG_DIR="$ND/logs/hadoop"
  export HADOOP_PID_DIR="$ND/pid"
  export HADOOP_IDENT_STRING="$nodo"
  export HADOOP_TMP="$ND/tmp/hadoop"
  export SPARK_HOME
  export SPARK_CONF_DIR="$ND/conf/spark"
  export SPARK_LOG_DIR="$ND/logs/spark"
  export SPARK_PID_DIR="$ND/pid"
  export SPARK_LOCAL_DIRS="$ND/tmp/spark"
  export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
  export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$JAVA_HOME/bin:$PATH"
  mkdir -p "$HADOOP_LOG_DIR" "$SPARK_LOG_DIR" "$SPARK_LOCAL_DIRS" "$HADOOP_TMP" "$ND/pid"
}

# Ejecuta un comando "dentro de la máquina" del nodo: namespace de UTS
# (hostname propio) y de montaje con su /etc/hosts, de modo que el nodo resuelve
# a sus pares por nombre igual que en un clúster de VMs. Los PIDs siguen siendo
# del host para que los scripts de parada puedan detener los daemons.
en_nodo() {
  local nodo="$1"; shift
  local hosts; hosts="${ND:-$(nodo_dir "$nodo")}/etc/hosts"
  local cmd; printf -v cmd '%q ' "$@"
  exec unshare -Ur -m -u bash -c \
    "mount --bind '$hosts' /etc/hosts && hostname '$nodo' 2>/dev/null; cd '$ND' && exec $cmd"
}
