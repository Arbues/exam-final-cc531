#!/usr/bin/env bash
# Genera la configuración de los 3 nodos del clúster y del nodo único de
# comparación. Idempotente: se puede correr las veces que haga falta.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/comun.sh"
require_binarios

rep() { # rep <archivo> CLAVE=valor ...
  local f="$1"; shift
  local kv k v
  for kv in "$@"; do k="${kv%%=*}"; v="${kv#*=}"; sed -i "s|@${k}@|${v}|g" "$f"; done
}

# genera_nodo <nombre> <ip> <repl> <cores> <mem> <ui_off> <dir> <cluster:si|no>
genera_nodo() {
  local nodo="$1" ip="$2" repl="$3" cores="$4" mem="$5" ui_off="$6" nd="$7" cluster="$8" dn_off="${9:-0}"
  local fs_uri spark_uri hms nn_host
  if [[ "$cluster" == "si" ]]; then
    fs_uri="$NN_URI"; spark_uri="$SPARK_MASTER_URI"; hms="$HMS_URI"; nn_host="master"
  else
    fs_uri="$NU_URI"; spark_uri="$NU_SPARK_URI"; hms="$NU_HMS_URI"; nn_host="nodo1"
  fi

  mkdir -p "$nd"/conf/hadoop "$nd"/conf/spark "$nd"/data/hdfs/name "$nd"/data/hdfs/data \
           "$nd"/logs/hadoop "$nd"/logs/spark "$nd"/tmp/hadoop "$nd"/tmp/spark "$nd"/pid "$nd"/etc

  # /etc/hosts privado del nodo: resolución por nombre de todos los nodos
  {
    echo "127.0.0.1 localhost"
    if [[ "$cluster" == "si" ]]; then
      for f in "${NODOS[@]}"; do IFS='|' read -r nn nip _ <<<"$f"; echo "$nip $nn"; done
    else
      echo "$ip nodo1"
      # alias documentado en docs/04-nodo-unico.md §3.3: los .scala escriben el
      # resumen en hdfs://master:9000/... y en nodo1 debe caer en su propio HDFS
      echo "$ip master"
    fi
  } > "$nd/etc/hosts"

  # ---------------- HADOOP ----------------
  cat > "$nd/conf/hadoop/core-site.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property><name>fs.defaultFS</name><value>@FS@</value></property>
  <property><name>hadoop.tmp.dir</name><value>@TMP@/hadoop</value></property>
  <property><name>fs.trash.interval</name><value>0</value></property>
  <property><name>hadoop.http.staticuser.user</name><value>arbues</value></property>
</configuration>
EOF
  rep "$nd/conf/hadoop/core-site.xml" "FS=$fs_uri" "TMP=$nd/tmp"

  cat > "$nd/conf/hadoop/hdfs-site.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property><name>dfs.replication</name><value>@REPL@</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://@ND@/data/hdfs/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://@ND@/data/hdfs/data</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>@NNH@:9000</value></property>
  <property><name>dfs.namenode.http-address</name><value>@NNH@:9870</value></property>
  <property><name>dfs.namenode.secondary.http-address</name><value>@NNH@:9868</value></property>
  <property><name>dfs.datanode.address</name><value>0.0.0.0:@DN@</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>0.0.0.0:@DNIPC@</value></property>
  <property><name>dfs.datanode.http.address</name><value>0.0.0.0:@DNHTTP@</value></property>
  <property><name>dfs.client.use.datanode.hostname</name><value>false</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.blocksize</name><value>134217728</value></property>
  <property><name>dfs.namenode.handler.count</name><value>40</value></property>
  <property><name>dfs.datanode.handler.count</name><value>20</value></property>
  <property><name>dfs.webhdfs.enabled</name><value>true</value></property>
</configuration>
EOF
  rep "$nd/conf/hadoop/hdfs-site.xml" "REPL=$repl" "ND=$nd" "NNH=$nn_host" \
      "DN=$((9866 + dn_off))" "DNIPC=$((9867 + dn_off))" "DNHTTP=$((9864 + dn_off))"

  cat > "$nd/conf/hadoop/mapred-site.xml" <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>mapreduce.framework.name</name><value>yarn</value></property>
</configuration>
EOF
  cat > "$nd/conf/hadoop/yarn-site.xml" <<'EOF'
<?xml version="1.0"?>
<configuration>
  <property><name>yarn.resourcemanager.hostname</name><value>@MASTER@</value></property>
  <property><name>yarn.nodemanager.aux-services</name><value>mapreduce_shuffle</value></property>
</configuration>
EOF
  rep "$nd/conf/hadoop/yarn-site.xml" "MASTER=$nn_host"

  cat > "$nd/conf/hadoop/hadoop-env.sh" <<EOF
export JAVA_HOME=$JAVA_HOME_CLUSTER
export HADOOP_HOME=$HADOOP_HOME
export HADOOP_CONF_DIR=$nd/conf/hadoop
export HADOOP_LOG_DIR=$nd/logs/hadoop
export HADOOP_PID_DIR=$nd/pid
export HADOOP_IDENT_STRING=$nodo
export HADOOP_HEAPSIZE_MAX=1024
EOF
  printf 'slave1\nslave2\n' > "$nd/conf/hadoop/workers"
  cp -f "$HADOOP_HOME/etc/hadoop/log4j.properties" "$nd/conf/hadoop/" 2>/dev/null || true

  # ---------------- SPARK ----------------
  cat > "$nd/conf/spark/spark-env.sh" <<EOF
export JAVA_HOME=$JAVA_HOME_CLUSTER
export HADOOP_HOME=$HADOOP_HOME
export HADOOP_CONF_DIR=$nd/conf/hadoop
export SPARK_CONF_DIR=$nd/conf/spark
export SPARK_LOG_DIR=$nd/logs/spark
export SPARK_PID_DIR=$nd/pid
export SPARK_LOCAL_DIRS=$nd/tmp/spark
export SPARK_DAEMON_MEMORY=1g
export SPARK_IDENT_STRING=$nodo
export SPARK_MASTER_HOST=$nn_host
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=$((8080 + ui_off))
export SPARK_WORKER_CORES=$cores
export SPARK_WORKER_MEMORY=$mem
export SPARK_WORKER_DIR=$nd/tmp/spark/work
export SPARK_WORKER_PORT=7078
export SPARK_WORKER_WEBUI_PORT=$((8081 + ui_off))
export SPARK_LOG_MAX_FILES=5
EOF

  cat > "$nd/conf/spark/spark-defaults.conf" <<EOF
spark.master                              $spark_uri
spark.eventLog.enabled                    true
spark.eventLog.dir                        $fs_uri/spark-logs
spark.history.fs.logDirectory             $fs_uri/spark-logs
spark.local.dir                           $nd/tmp/spark
spark.sql.warehouse.dir                   $fs_uri/user/hive/warehouse
spark.sql.catalogImplementation           hive
spark.serializer                          org.apache.spark.serializer.KryoSerializer
spark.driver.memory                       2g
spark.executor.memory                     1g
spark.executor.cores                      2
spark.sql.shuffle.partitions              16
spark.ui.port                             $((4040 + ui_off))
EOF

  cat > "$nd/conf/spark/hive-site.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property><name>hive.metastore.uris</name><value>$hms</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>$fs_uri/user/hive/warehouse</value></property>
  <property><name>hive.exec.scratchdir</name><value>/tmp/hive</value></property>
</configuration>
EOF
  log "configurado $nodo ($ip, repl=$repl, worker=${cores}c/${mem}, ui_off=$ui_off)"
}

# off del DataNode: slave1 usa los puertos clásicos (9866/9867/9864), slave2 los
# corre 20 puertos y el nodo único 100, para que no colisionen en el host.
for nodo in master slave1 slave2; do
  case "$nodo" in master) off=0; dnoff=0 ;; slave1) off=1; dnoff=0 ;; slave2) off=2; dnoff=20 ;; esac
  genera_nodo "$nodo" "$(nodo_ip "$nodo")" 2 4 2g "$off" "$(nodo_dir "$nodo")" si "$dnoff"
done

genera_nodo "nodo1" "$NU_IP" 1 8 4g 5 "$EXAM_DIR/nodo_unico" no 100

log "configuración generada en $NODOS_DIR y $EXAM_DIR/nodo_unico"
