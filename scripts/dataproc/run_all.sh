#!/usr/bin/env bash
# Toute l'expérience : préparation (une fois), puis PR + PPR sur 2, 4, 6 workers,
# d'abord sur l'échantillon 10 %, puis sur le graphe complet. Les clusters sont
# supprimés après usage (coût !).
# Usage : bash scripts/dataproc/run_all.sh [2 4 6]
set -euo pipefail
D="$(dirname "$0")"; source "$D/config.sh"
SIZES=${*:-"2 4 6"}

for N in $SIZES; do
  bash "$D/cluster.sh" create "$N"
  trap 'bash "$D/cluster.sh" delete '"$N" EXIT

  # Préparation .gz -> Parquet : une seule fois (lecture du .gz sur 1 cœur, temps mesuré à part).
  if ! gsutil -q stat "${PQ18_FULL}/edges/_SUCCESS"; then
    bash "$D/submit.sh" "$N" prepare.py --input "$RAW18" --output "$PQ18_FULL" --files "$PARTITIONS"
    bash "$D/submit.sh" "$N" prepare.py --input "$RAW18" --output "$PQ18_10" --files "$PARTITIONS" --sample 0.1
  fi

  bash "$D/submit.sh" "$N" pagerank.py --data "$PQ18_10" --out "${BUCKET}/results/sample10-${N}nodes" \
       --partitions "$PARTITIONS" --label "sample10-${N}nodes" --source "$SOURCE_ID"
  bash "$D/submit.sh" "$N" pagerank.py --data "$PQ18_FULL" --out "${BUCKET}/results/full-${N}nodes" \
       --partitions "$PARTITIONS" --label "full-${N}nodes" --source "$SOURCE_ID"

  # Bonus 2008 (sur le plus gros cluster)
  if [ "$N" = 6 ] && gsutil -q stat "$RAW08"; then
    gsutil -q stat "${PQ08_FULL}/edges/_SUCCESS" || \
      bash "$D/submit.sh" "$N" prepare.py --input "$RAW08" --output "$PQ08_FULL" --files "$PARTITIONS"
    bash "$D/submit.sh" "$N" pagerank.py --data "$PQ08_FULL" --out "${BUCKET}/results/2008-${N}nodes" \
         --partitions "$PARTITIONS" --label "2008-${N}nodes" --source "$SOURCE_ID"
  fi

  bash "$D/cluster.sh" delete "$N"; trap - EXIT
done
bash "$D/collect.sh"
