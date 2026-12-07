#!/usr/bin/env bash
# Usage : cluster.sh create|delete NB_WORKERS
set -euo pipefail
source "$(dirname "$0")/config.sh"
ACTION=$1; N=$2; NAME="pagerank-${N}w"
if [ "$ACTION" = create ]; then
  gcloud dataproc clusters create "$NAME" --project "$PROJECT_ID" --region "$REGION" --zone "$ZONE" \
    --image-version "$IMAGE" \
    --master-machine-type "$MASTER_MACHINE" --master-boot-disk-size "$DISK_GB" --master-boot-disk-type pd-standard \
    --num-workers "$N" --worker-machine-type "$MACHINE" --worker-boot-disk-size "$DISK_GB" --worker-boot-disk-type pd-standard \
    --enable-component-gateway --max-idle 30m
else
  gcloud dataproc clusters delete "$NAME" --project "$PROJECT_ID" --region "$REGION" --quiet
fi
