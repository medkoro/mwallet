#!/usr/bin/env bash
set -euo pipefail

LOCAL_CSV="${1:-data/paysim.csv}"
HDFS_DEST="/data/raw/batch/paysim.csv"

if [ ! -f "$LOCAL_CSV" ]; then
  echo "Local CSV not found: $LOCAL_CSV" >&2
  exit 1
fi

echo "Creating HDFS directory /data/raw/batch ..."
hdfs dfs -mkdir -p /data/raw/batch

if hdfs dfs -test -e "$HDFS_DEST"; then
  echo "HDFS file already exists: $HDFS_DEST (skip upload)"
else
  echo "Uploading $LOCAL_CSV to $HDFS_DEST ..."
  hdfs dfs -put "$LOCAL_CSV" "$HDFS_DEST"
fi

echo "Done."
hdfs dfs -ls -h /data/raw/batch
