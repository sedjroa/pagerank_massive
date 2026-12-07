"""
Préparation des données WikiLinkGraphs (exécutée UNE fois par jeu de données).

Problème : le fichier .csv.gz n'est pas découpable (gzip n'a pas de points de
synchronisation), Spark le lit donc avec UNE seule tâche, donc un seul cœur,
quelle que soit la taille du cluster.

Solution : on paie ce coût séquentiel une seule fois. On lit le .gz, on
redistribue immédiatement les lignes (repartition) et on écrit le graphe en
Parquet (format colonnaire, compressé en Snappy par blocs, donc découpable)
en K fichiers. Toutes les exécutions suivantes (PR, PPR, 2/4/6 nœuds) lisent
ce Parquet en parallèle avec tous les cœurs.

On ne garde que les identifiants entiers pour les arcs (src, dst), ce qui
divise la taille par ~10, et on écrit à part une table (id, title) qui ne sert
qu'à afficher les résultats.

Variante (voir README) : décompresser en flux vers GCS
(gsutil cat x.gz | gunzip | gsutil cp - x.tsv) puis lire le TSV en parallèle.

Usage :
  spark-submit prepare.py --input gs://B/enwiki.wikilink_graph.2018-03-01.csv.gz \
      --output gs://B/parquet/enwiki-2018 [--sample 0.1] [--files 64]
"""
import argparse
import json
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

SCHEMA = StructType([
    StructField("page_id_from", IntegerType(), False),
    StructField("page_title_from", StringType(), True),
    StructField("page_id_to", IntegerType(), False),
    StructField("page_title_to", StringType(), True),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="TSV (.csv.gz ou non) WikiLinkGraphs")
    ap.add_argument("--output", required=True, help="dossier de sortie (edges/, pages/)")
    ap.add_argument("--sample", type=float, default=1.0,
                    help="fraction des liens à garder (0.1 = 10%%)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--files", type=int, default=64, help="nombre de fichiers Parquet")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("wikilinks-prepare").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.perf_counter()

    raw = (spark.read
           .option("header", "true").option("sep", "\t")
           .option("quote", "")          # les titres peuvent contenir des "
           .option("mode", "DROPMALFORMED")
           .schema(SCHEMA)
           .csv(args.input))
    n_input_partitions = raw.rdd.getNumPartitions()  # info seulement : 1 pour un .gz

    if args.sample < 1.0:
        raw = raw.sample(withReplacement=False, fraction=args.sample, seed=args.seed)

    # Repartition juste après la lecture : seule la décompression reste sur 1 cœur,
    # tout le reste (dédoublonnage, écriture) est parallèle.
    raw = raw.where(F.col("page_id_from").isNotNull() & F.col("page_id_to").isNotNull())
    raw = raw.repartition(args.files).cache()

    edges = (raw.select(F.col("page_id_from").alias("src"), F.col("page_id_to").alias("dst"))
             .dropDuplicates())
    edges.write.mode("overwrite").parquet(args.output + "/edges")

    pages = (raw.select(F.col("page_id_from").alias("id"), F.col("page_title_from").alias("title"))
             .unionByName(raw.select(F.col("page_id_to").alias("id"),
                                     F.col("page_title_to").alias("title")))
             .dropDuplicates(["id"]))
    pages.write.mode("overwrite").parquet(args.output + "/pages")

    elapsed = time.perf_counter() - t0
    e = spark.read.parquet(args.output + "/edges")
    stats = {
        "input": args.input,
        "sample": args.sample,
        "input_partitions_read": n_input_partitions,
        "edges": e.count(),
        "pages": spark.read.parquet(args.output + "/pages").count(),
        "parquet_files": args.files,
        "prepare_seconds": round(elapsed, 1),
    }
    print(json.dumps(stats, indent=2))
    spark.createDataFrame([(json.dumps(stats),)], ["json"]).coalesce(1) \
        .write.mode("overwrite").text(args.output + "/_prepare_stats")
    spark.stop()


if __name__ == "__main__":
    main()
