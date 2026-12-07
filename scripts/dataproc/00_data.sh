#!/usr/bin/env bash
# Copie les données de Zenodo vers GCS, en flux (rien n'est stocké en local).
# À lancer une fois, par exemple depuis Cloud Shell.
set -euo pipefail
source "$(dirname "$0")/config.sh"
gcloud config set project "$PROJECT_ID"
gcloud services enable dataproc.googleapis.com storage.googleapis.com
gsutil ls "$BUCKET" >/dev/null 2>&1 || gsutil mb -l "$REGION" "$BUCKET"

Z="https://zenodo.org/records/2539424/files"
gsutil -q stat "$RAW18" || curl -L "$Z/enwiki.wikilink_graph.2018-03-01.csv.gz?download=1" | gsutil cp - "$RAW18"
gsutil -q stat "$RAW08" || curl -L "$Z/enwiki.wikilink_graph.2008-03-01.csv.gz?download=1" | gsutil cp - "$RAW08"   # bonus
gsutil ls -l "${BUCKET}/raw/"
