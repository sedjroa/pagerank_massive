"""
PageRank et PageRank personnalisé (PPR) sur le graphe des liens de Wikipedia,
en PySpark DataFrame uniquement (ni RDD, ni GraphFrames).

  r(p) <- (1-d)·v(p) + d·( sum_{u->p} r(u)/deg(u) + v(p)·D )

  D = somme des rangs des pages sans lien sortant (dangling), redistribuée selon v.
  PR  : v(p) = 1/N
  PPR : v(source) = 1, 0 ailleurs (source = Nantes, id 67453)
  r0 = v, 20 itérations, d = 0.85.

Co-partitionnement (pas de shuffle sur la jointure liens/rangs)
---------------------------------------------------------------
Les DataFrame n'ont pas de partitionBy(), mais le planificateur de Spark SQL
suit la propriété « outputPartitioning » de chaque opérateur :
  * links    = repartition(P, "src")  -> hashpartitioning(src, P), mis en cache ;
  * vertices = repartition(P, "id")   -> hashpartitioning(id,  P), mis en cache ;
  * le groupBy("dst") des contributions produit hashpartitioning(dst, P)
    (spark.sql.shuffle.partitions = P), c'est LE shuffle de l'itération ;
  * la jointure vertices ⟕ contributions (id = dst) est donc déjà co-partitionnée,
    et son résultat (les nouveaux rangs) est hashpartitioning(id, P) ;
  * à l'itération suivante, ranks ⋈ links (id = src) est co-partitionnée :
    même fonction de hachage (Murmur3), mêmes P partitions -> aucun Exchange.

Couper la lignée : localCheckpoint(eager=True) à chaque itération. Le plan
logique est remplacé par un LogicalRDD qui CONSERVE l'outputPartitioning du
plan physique : le co-partitionnement survit au checkpoint (vérifié par
explain() à l'itération 2, qui lit les rangs checkpointés).

AQE est désactivée (spark.sql.adaptive.enabled=false) : le regroupement
adaptatif des partitions (coalescePartitions) changerait le nombre de
partitions du shuffle et casserait le co-partitionnement. Le broadcast est
désactivé pour que le plan soit le même quelle que soit la taille des données.

Usage :
  spark-submit pagerank.py --data gs://B/parquet/enwiki-2018 --out gs://B/results/run1 \
      --partitions 64 --mode both
"""
import argparse
import gc
import json
import os
import re
import time

from pyspark.sql import SparkSession, functions as F

NANTES = 67453


# --------------------------------------------------------------------------
# Spark session
# --------------------------------------------------------------------------
def make_spark(app, partitions, aqe=False, master=None):
    b = SparkSession.builder.appName(app)
    if master:
        b = b.master(master)
    b = (b.config("spark.sql.shuffle.partitions", str(partitions))
          .config("spark.sql.adaptive.enabled", "true" if aqe else "false")
          .config("spark.sql.autoBroadcastJoinThreshold", "-1"))
    return b.getOrCreate()


# --------------------------------------------------------------------------
# Préparation : graphe co-partitionné
# --------------------------------------------------------------------------
def build_graph(edges, partitions):
    """edges(src:int, dst:int) -> (links, vertices, N, nb liens), matérialisés.

    links(src, dst, w=1/deg(src))   hashpartitioning(src, P), trié par src
    vertices(id, dangling:boolean)   hashpartitioning(id, P),  trié par id

    Les deux tables sont matérialisées par localCheckpoint(eager=True) (blocs
    MEMORY_AND_DISK sur les exécuteurs) : leur plan devient un simple
    « Scan ExistingRDD » qui garde outputPartitioning/outputOrdering, si bien
    que le plan d'une itération ne contient plus que le travail de l'itération.
    """
    edges = edges.select("src", "dst")
    # Pas de cast inutile : un alias « cast(src) AS src » change l'identifiant de
    # l'attribut et le partitionnement mémorisé par le checkpoint ne serait plus
    # reconnu (Spark rajouterait un Exchange sur la jointure).
    for c, t in edges.dtypes:
        if t != "int":
            edges = edges.withColumn(c, F.col(c).cast("int"))
    deg = edges.groupBy("src").agg(F.count(F.lit(1)).alias("deg"))

    links = (edges.join(deg, "src")
             .select("src", "dst", (F.lit(1.0) / F.col("deg")).alias("w"))
             .repartition(partitions, "src")
             .sortWithinPartitions("src")
             .localCheckpoint(eager=True))

    ids = (edges.select(F.col("src").alias("id"))
           .union(edges.select(F.col("dst").alias("id")))
           .distinct())
    vertices = (ids.join(deg.withColumnRenamed("src", "id"), "id", "left")
                .select("id", F.col("deg").isNull().alias("dangling"))
                .repartition(partitions, "id")
                .sortWithinPartitions("id")
                .localCheckpoint(eager=True))

    n_links = links.count()
    n = vertices.count()
    return links, vertices, n, n_links


# --------------------------------------------------------------------------
# Une itération
# --------------------------------------------------------------------------
def v_column(kind, n, source):
    if kind == "pr":
        return F.lit(1.0 / n)
    return F.when(F.col("id") == F.lit(source), F.lit(1.0)).otherwise(F.lit(0.0))


def iteration_plan(ranks, links, vertices, v, d, dangling_mass):
    """Construit le DataFrame des nouveaux rangs (paresseux)."""
    contrib = (ranks.join(links, ranks["id"] == links["src"])          # co-partitionné
               .groupBy("dst")                                          # LE shuffle
               .agg(F.sum(F.col("r") * F.col("w")).alias("c")))
    return (vertices.join(contrib, vertices["id"] == contrib["dst"], "left")  # co-partitionné
            .select("id", "dangling",
                    ((1.0 - d) * v + d * (F.coalesce(F.col("c"), F.lit(0.0))
                                          + v * F.lit(dangling_mass))).alias("r")))


def rank_stats(ranks):
    row = ranks.agg(F.sum("r").alias("s"),
                    F.sum(F.when(F.col("dangling"), F.col("r")).otherwise(0.0)).alias("D")
                    ).first()
    return float(row["s"]), float(row["D"] or 0.0)


def plan_string(df, mode="formatted"):
    """Récupère le texte de explain() (sans RDD)."""
    return df._jdf.queryExecution().explainString(
        df.sparkSession._jvm.org.apache.spark.sql.execution.ExplainMode.fromString(mode))


def count_exchanges(plan_text):
    """Nombre d'opérateurs Exchange (shuffle) dans l'arbre du plan physique."""
    physical = plan_text.split("== Physical Plan ==")[-1].strip("\n")
    tree = physical.split("\n\n")[0]          # mode formatted : l'arbre vient en premier
    return sum(1 for line in tree.splitlines()
               if re.search(r"\bExchange\b", line) and "Reused" not in line)


def pagerank(spark, links, vertices, n, kind="pr", source=NANTES, d=0.85, iters=20,
             checkpoint="local", explain_at=2, log=print):
    """Renvoie (ranks DataFrame, dict de métriques)."""
    v = v_column(kind, n, source)
    ranks = vertices.select("id", "dangling", v.alias("r"))
    ranks = ranks.localCheckpoint(eager=True) if checkpoint == "local" else ranks.checkpoint(eager=True)
    s, D = rank_stats(ranks)

    metrics = {"kind": kind, "iterations": [], "sums": [s]}
    plan = None
    for it in range(1, iters + 1):
        t = time.perf_counter()
        new = iteration_plan(ranks, links, vertices, v, d, D)
        if it == explain_at:
            plan = plan_string(new, "formatted")
            ext = plan_string(new, "extended")
        if checkpoint == "local":
            new = new.localCheckpoint(eager=True)      # coupe la lignée, garde le partitionnement
        else:
            new = new.checkpoint(eager=True)           # version fiable (HDFS/GCS)
        s, D = rank_stats(new)                          # somme = 1 ? + masse dangling pour l'itération suivante
        dt = time.perf_counter() - t
        ranks = new
        if it % 5 == 0:
            # Les blocs des anciens checkpoints sont libérés par le ContextCleaner de
            # Spark quand le DataFrame n'est plus référencé : on force un GC côté
            # Python et JVM pour ne pas accumuler 20 versions des rangs en mémoire.
            gc.collect()
            spark.sparkContext._jvm.System.gc()
        metrics["iterations"].append(round(dt, 3))
        metrics["sums"].append(s)
        log(f"[{kind}] iteration {it:2d}  sum(r) = {s:.12f}  D = {D:.6f}  {dt:.2f}s")

    if plan is not None:
        metrics["explain_formatted"] = plan
        metrics["explain_extended"] = ext
        metrics["exchanges_in_iteration"] = count_exchanges(plan)
        if metrics["exchanges_in_iteration"] != 1:
            log(f"ATTENTION : {metrics['exchanges_in_iteration']} Exchange dans le plan "
                "d'une itération (attendu : 1). Vérifier AQE / nombre de partitions.")
    return ranks, metrics


# --------------------------------------------------------------------------
# Résultats
# --------------------------------------------------------------------------
def top(ranks, pages, col, k=20):
    df = ranks.orderBy(F.col(col).desc()).limit(k)
    if pages is not None:
        df = df.join(pages, "id", "left").orderBy(F.col(col).desc())
    return [r.asDict() for r in df.collect()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, help="sortie de prepare.py (edges/, pages/)")
    ap.add_argument("--out", required=True, help="dossier local ou gs:// pour les résultats")
    ap.add_argument("--partitions", type=int, default=64)
    ap.add_argument("--mode", choices=["pr", "ppr", "both"], default="both")
    ap.add_argument("--source", type=int, default=NANTES)
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--damping", type=float, default=0.85)
    ap.add_argument("--checkpoint", choices=["local", "reliable"], default="local")
    ap.add_argument("--checkpoint-dir", default=None)
    ap.add_argument("--aqe", action="store_true", help="laisser AQE actif (expérience)")
    ap.add_argument("--label", default="", help="ex. 2nodes, 4nodes, 6nodes")
    ap.add_argument("--master", default=None)
    args = ap.parse_args()

    spark = make_spark(f"pagerank-{args.label}", args.partitions, args.aqe, args.master)
    spark.sparkContext.setLogLevel("WARN")
    if args.checkpoint == "reliable":
        spark.sparkContext.setCheckpointDir(args.checkpoint_dir or args.out + "/_ckpt")
    d = args.damping

    # ---- préparation (lecture, découpage, partitionnement) ----
    t0 = time.perf_counter()
    edges = spark.read.parquet(args.data + "/edges")
    links, vertices, n, n_links = build_graph(edges, args.partitions)
    prep = time.perf_counter() - t0
    print(f"preparation : N = {n} pages, {n_links} liens, {prep:.1f}s")
    pages = spark.read.parquet(args.data + "/pages")

    src_row = links.where(F.col("src") == args.source).count()
    sc = spark.sparkContext
    result = {
        "label": args.label, "N": n, "links": n_links, "partitions": args.partitions,
        "executors_cores": sc.defaultParallelism, "aqe": args.aqe,
        "checkpoint": args.checkpoint, "prepare_seconds": round(prep, 2),
        "source": args.source, "source_out_degree": src_row,
    }

    ranks_pr = ranks_ppr = None
    if args.mode in ("pr", "both"):
        ranks_pr, m = pagerank(spark, links, vertices, n, "pr", args.source, d, args.iters,
                               args.checkpoint)
        result["pr"] = m
        result["top20_pr"] = top(ranks_pr.select("id", "r"), pages, "r")
    if args.mode in ("ppr", "both"):
        ranks_ppr, m = pagerank(spark, links, vertices, n, "ppr", args.source, d, args.iters,
                                args.checkpoint)
        result["ppr"] = m
        result["top20_ppr"] = top(ranks_ppr.select("id", "r"), pages, "r")

    if ranks_pr is not None and ranks_ppr is not None:
        # Seuil : toute page liée depuis Nantes reçoit au moins d·(1-d)/deg(Nantes)
        # (r(Nantes) >= 1-d grâce à la téléportation). On ne garde que les pages au
        # moins aussi visitées que le « moins favorisé » des voisins directs de Nantes.
        tau = d * (1 - d) / max(src_row, 1)
        both = (ranks_ppr.select("id", F.col("r").alias("ppr"))
                .join(ranks_pr.select("id", F.col("r").alias("pr")), "id")
                .withColumn("ratio", F.col("ppr") / F.col("pr")))
        both = both.persist()
        result["ratio_threshold"] = tau
        result["ratio_kept_pages"] = both.where(F.col("ppr") >= tau).count()
        result["ratio_kept_ppr_mass"] = both.where(F.col("ppr") >= tau).agg(F.sum("ppr")).first()[0]
        result["top20_ratio"] = top(both.where(F.col("ppr") >= tau), pages, "ratio")
        # Sensibilité au seuil (pour justifier le choix dans le README)
        result["top20_ratio_sensitivity"] = {}
        for name, t in [("no_threshold", 0.0), ("tau/10", tau / 10), ("tau*10", tau * 10)]:
            result["top20_ratio_sensitivity"][name] = [
                r["title"] for r in top(both.where(F.col("ppr") >= t), pages, "ratio")]
        (both.join(pages, "id", "left").orderBy(F.col("ppr").desc()).limit(10000)
         .coalesce(1).write.mode("overwrite").option("header", True).csv(args.out + "/top10000_ppr_csv"))

    for name, rk in (("pr", ranks_pr), ("ppr", ranks_ppr)):
        if rk is not None:
            rk.select("id", "r").write.mode("overwrite").parquet(f"{args.out}/ranks_{name}")

    js = json.dumps(result, indent=2, ensure_ascii=False)
    if args.out.startswith("gs://") or args.out.startswith("hdfs://"):
        spark.createDataFrame([(js,)], ["json"]).coalesce(1).write.mode("overwrite") \
            .text(args.out + "/metrics_json")
    else:
        os.makedirs(args.out, exist_ok=True)
        with open(os.path.join(args.out, "metrics.json"), "w") as f:
            f.write(js)
    print(js)
    spark.stop()


if __name__ == "__main__":
    main()
