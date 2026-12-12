#!/usr/bin/env bash
set -euo pipefail

service ssh start

for host in hadoop-slave1 hadoop-slave2; do
  echo "waiting for ${host}:22"
  until (echo > "/dev/tcp/${host}/22") >/dev/null 2>&1; do
    sleep 1
  done
done

if [ ! -f /root/hdfs/namenode/current/VERSION ]; then
  echo "formatting HDFS NameNode"
  hdfs namenode -format -force -nonInteractive
fi

start-dfs.sh
start-yarn.sh
sleep 5

hdfs dfs -mkdir -p \
  /data/raw/batch /data/raw/stream /data/processed \
  /models /data/checkpoints /data/dlq
hdfs dfs -chmod -R 777 /data /models

tail -f /dev/null
