#!/usr/bin/env bash
# Usage : submit.sh NB_WORKERS script.py [args du script...]
# Un exécuteur de 4 cœurs par worker, allocation dynamique coupée : les mesures
# sont comparables d'un cluster à l'autre.
set -euo pipefail
source "$(dirname "$0")/config.sh"
N=$1; SCRIPT=$2; shift 2
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
gcloud dataproc jobs submit pyspark "$ROOT/src/$SCRIPT" \
  --project "$PROJECT_ID" --region "$REGION" --cluster "pagerank-${N}w" \
  --properties "spark.dynamicAllocation.enabled=false,spark.executor.instances=${N},spark.executor.cores=4,spark.executor.memory=9g,spark.executor.memoryOverhead=1g,spark.driver.memory=6g,spark.sql.adaptive.enabled=false" \
  -- "$@"
