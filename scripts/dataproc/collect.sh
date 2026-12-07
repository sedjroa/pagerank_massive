#!/usr/bin/env bash
# Rapatrie les métriques et génère les tableaux Markdown du README.
set -euo pipefail
D="$(dirname "$0")"; source "$D/config.sh"
ROOT="$(cd "$D/../.." && pwd)"; OUT="$ROOT/results"
mkdir -p "$OUT"
for run in $(gsutil ls "${BUCKET}/results/" | xargs -n1 basename); do
  mkdir -p "$OUT/$run"
  gsutil cat "${BUCKET}/results/$run/metrics_json/part-*" > "$OUT/$run/metrics.json" || continue
  gsutil cp "${BUCKET}/results/$run/top10000_ppr_csv/part-*.csv" "$OUT/$run/top10000_ppr.csv" 2>/dev/null || true
  gsutil cat "${PQ18_FULL}/_prepare_stats/part-*" > "$OUT/prepare_full.json" 2>/dev/null || true
done
for set in sample10 full; do
  files=$(ls "$OUT"/${set}-{2,4,6}nodes/metrics.json 2>/dev/null || true)
  [ -n "$files" ] && python3 "$ROOT/tools/make_report.py" $files > "$OUT/report_${set}.md"
done
[ -f "$OUT/2008-6nodes/metrics.json" ] && python3 "$ROOT/tools/make_report.py" "$OUT/2008-6nodes/metrics.json" > "$OUT/report_2008.md"
ls -la "$OUT"
