# ---- À ADAPTER ----------------------------------------------------------
export PROJECT_ID="mon-projet-gcp"          # gcloud projects list
export REGION="europe-west1"
export ZONE="europe-west1-b"
export BUCKET="gs://${PROJECT_ID}-pagerank" # bucket GCS (créé par 00_data.sh)
# ---- Matériel : IDENTIQUE pour toutes les configurations -----------------
# 1 maître + N workers n2-standard-4 (4 vCPU, 16 Go).
# 6 workers -> 6*4 + 4 (maître) = 28 vCPU <= 32 vCPU de quota.
export MACHINE="n2-standard-4"
export MASTER_MACHINE="n2-standard-4"
export DISK_GB=100
export IMAGE="2.2-debian12"                 # Spark 3.5
# Même nombre de partitions pour toutes les tailles de cluster : le travail est
# identique, seul le parallélisme change. 48 est un multiple de 8, 16 et 24
# cœurs (2, 4, 6 workers) : pas de vague de tâches incomplète.
export PARTITIONS=48
export SOURCE_ID=67453                      # Nantes
# ------------------------------------------------------------------------
export RAW18="${BUCKET}/raw/enwiki.wikilink_graph.2018-03-01.csv.gz"
export RAW08="${BUCKET}/raw/enwiki.wikilink_graph.2008-03-01.csv.gz"
export PQ18_FULL="${BUCKET}/parquet/enwiki-2018-full"
export PQ18_10="${BUCKET}/parquet/enwiki-2018-sample10"
export PQ08_FULL="${BUCKET}/parquet/enwiki-2008-full"
