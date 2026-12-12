#!/usr/bin/env bash
# Applique le profil mémoire 10 Go aux conteneurs créés à la main
# (hadoop-master, hadoop-slave1, hadoop-slave2, kafka). Pour la stack
# docker compose, le profil est déjà intégré à l'image (infra/hadoop/Dockerfile).
#
# Usage : bash scripts/apply_10gb_profile.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CONF="$ROOT/infra/hadoop/conf"
HCONF=/usr/local/hadoop/etc/hadoop

echo "== 1. Arrêt de YARN/HDFS"
docker exec hadoop-master bash -c 'stop-yarn.sh; stop-dfs.sh' || true

echo "== 2. Copie des fichiers de configuration"
for c in hadoop-master hadoop-slave1 hadoop-slave2; do
  docker cp "$CONF/yarn-site.xml"          "$c:$HCONF/yarn-site.xml"
  docker cp "$CONF/capacity-scheduler.xml" "$c:$HCONF/capacity-scheduler.xml"
  docker cp "$CONF/workers"                "$c:$HCONF/workers"
  docker cp "$CONF/spark-defaults.conf"    "$c:/usr/local/spark/conf/spark-defaults.conf"
  docker cp "$CONF/hadoop-env-10gb.sh"     "$c:/tmp/hadoop-env-10gb.sh"
  # Ajout idempotent du bloc de heaps dans hadoop-env.sh
  docker exec "$c" bash -c "grep -q 'profil 10 Go' $HCONF/hadoop-env.sh \
    || cat /tmp/hadoop-env-10gb.sh >> $HCONF/hadoop-env.sh"
done

echo "== 3. Plafonds mémoire Docker"
docker update --memory 2816m --memory-swap 2816m hadoop-master
docker update --memory 2560m --memory-swap 2560m hadoop-slave1 hadoop-slave2
docker update --memory 768m  --memory-swap 768m  kafka
docker update --memory 384m  --memory-swap 384m  mwallet-postgres 2>/dev/null || true

echo "== 4. Redémarrage de HDFS et YARN"
docker exec hadoop-master bash -c 'start-dfs.sh && start-yarn.sh'
sleep 10
docker exec hadoop-master hdfs dfsadmin -safemode wait
docker exec hadoop-master yarn node -list -showDetails 2>/dev/null \
  | grep -E 'Node-Id|hadoop-slave|Configured Resources' || true
docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}' \
  hadoop-master hadoop-slave1 hadoop-slave2 kafka
