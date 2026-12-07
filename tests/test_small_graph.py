"""
Validation sur de petits graphes : comparaison avec networkx.pagerank.

networkx traite les pages sans lien sortant exactement comme l'énoncé :
leur rang est redistribué selon le vecteur de personnalisation (paramètre
`dangling` par défaut = personalization). On compare donc :
  * PR  : nx.pagerank(G, alpha=0.85)
  * PPR : nx.pagerank(G, alpha=0.85, personalization={source: 1})
networkx itère jusqu'à convergence (tol très petite) ; on compare donc avec
notre version poussée à 100 itérations, et on vérifie aussi 20 itérations
contre une implantation numpy de référence de la formule exacte.

Lancer :  python tests/test_small_graph.py
"""
import os
import sys

import networkx as nx
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pagerank import build_graph, count_exchanges, make_spark, pagerank  # noqa: E402

D = 0.85


def numpy_reference(edges, nodes, v, iters):
    idx = {u: i for i, u in enumerate(nodes)}
    n = len(nodes)
    out = {}
    for s, t in edges:
        out.setdefault(s, []).append(t)
    r = v.copy()
    for _ in range(iters):
        new = np.zeros(n)
        for s, ts in out.items():
            for t in ts:
                new[idx[t]] += r[idx[s]] / len(ts)
        dang = sum(r[idx[u]] for u in nodes if u not in out)
        r = (1 - D) * v + D * (new + v * dang)
    return dict(zip(nodes, r))


def check(spark, name, edges, source, partitions=4):
    G = nx.DiGraph()
    G.add_edges_from(edges)
    nodes = sorted(G.nodes())
    df = spark.createDataFrame(edges, ["src", "dst"])
    links, vertices, n, _ = build_graph(df, partitions)
    assert n == len(nodes)

    worst = 0.0
    for kind in ("pr", "ppr"):
        pers = None if kind == "pr" else {source: 1.0}
        v = np.full(len(nodes), 1.0 / len(nodes)) if kind == "pr" else \
            np.array([1.0 if u == source else 0.0 for u in nodes])

        # 1) 20 itérations : comparaison exacte avec la formule (numpy)
        rk, m = pagerank(spark, links, vertices, n, kind, source, D, 20, log=lambda *_: None)
        ours = {r["id"]: r["r"] for r in rk.collect()}
        ref = numpy_reference(edges, nodes, v, 20)
        err20 = max(abs(ours[u] - ref[u]) for u in nodes)
        assert err20 < 1e-12, (name, kind, err20)
        assert all(abs(s - 1) < 1e-9 for s in m["sums"]), m["sums"]
        assert m["exchanges_in_iteration"] == 1, m["explain_formatted"]

        # 2) convergence : comparaison avec networkx
        rk, _ = pagerank(spark, links, vertices, n, kind, source, D, 100, log=lambda *_: None)
        ours = {r["id"]: r["r"] for r in rk.collect()}
        nxr = nx.pagerank(G, alpha=D, personalization=pers, tol=1e-14, max_iter=1000)
        errnx = max(abs(ours[u] - nxr[u]) for u in nodes)
        assert errnx < 1e-9, (name, kind, errnx)
        same_order = sorted(nodes, key=lambda u: -ours[u])[:10] == \
            sorted(nodes, key=lambda u: -nxr[u])[:10]
        print(f"  {name:28s} {kind:3s}  N={n:5d}  |20 it - numpy|={err20:.1e}  "
              f"|100 it - networkx|={errnx:.1e}  top10 identique={same_order}  "
              f"Exchange/itération={m['exchanges_in_iteration']}")
        worst = max(worst, errnx)
    return worst


def main():
    spark = make_spark("pagerank-tests", partitions=4, master="local[4]")
    spark.sparkContext.setLogLevel("ERROR")
    print("Comparaison avec networkx.pagerank :")

    # Petit graphe à la main, avec une page sans lien sortant (5) et une page
    # qui n'est que source (6).
    toy = [(1, 2), (1, 3), (2, 3), (3, 1), (4, 3), (3, 5), (6, 1), (6, 4)]
    check(spark, "jouet (dangling)", toy, source=1)

    # Graphe aléatoire orienté avec beaucoup de pages sans lien sortant.
    g = nx.gnp_random_graph(300, 0.02, seed=1, directed=True)
    edges = [(int(a), int(b)) for a, b in g.edges()]
    check(spark, "aléatoire G(300, 0.02)", edges, source=edges[0][0])

    # Graphe sans échelle (proche du web / de Wikipedia)
    g = nx.scale_free_graph(2000, seed=7)
    edges = sorted({(int(a), int(b)) for a, b in g.edges() if a != b})
    check(spark, "sans échelle (2000 pages)", edges, source=edges[0][0])

    print("OK : tous les tests passent.")
    spark.stop()


if __name__ == "__main__":
    main()
