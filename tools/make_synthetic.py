"""Génère un faux fichier au format WikiLinkGraphs (TSV gzip, 4 colonnes) pour
tester toute la chaîne (prepare.py -> pagerank.py) sans télécharger 2,4 Go.
Graphe orienté à degrés en loi de puissance (attachement préférentiel approché).
L'id 67453 s'appelle « Nantes ».
Usage : python make_synthetic.py out.csv.gz --nodes 1000000 --avg-degree 10
"""
import argparse, gzip
import numpy as np

ap = argparse.ArgumentParser()
ap.add_argument("out"); ap.add_argument("--nodes", type=int, default=1_000_000)
ap.add_argument("--avg-degree", type=float, default=10); ap.add_argument("--seed", type=int, default=0)
a = ap.parse_args()
rng = np.random.default_rng(a.seed)
ids = rng.choice(np.arange(1, 60 * a.nodes), size=a.nodes, replace=False)
ids[0] = 67453
m = int(a.nodes * a.avg_degree)
# popularité en loi de Zipf pour les cibles, degrés sortants géométriques ; 10 % sans lien sortant
pop = 1.0 / np.arange(1, a.nodes + 1) ** 0.9; pop /= pop.sum()
src = rng.integers(0, int(a.nodes * 0.9), size=m)
dst = rng.choice(a.nodes, size=m, p=pop)
order = np.argsort(src, kind="stable")
src, dst = src[order], dst[order]
title = lambda i: "Nantes" if ids[i] == 67453 else f"Page_{ids[i]}"
with gzip.open(a.out, "wt", compresslevel=1) as f:
    f.write("page_id_from\tpage_title_from\tpage_id_to\tpage_title_to\n")
    for s, t in zip(src.tolist(), dst.tolist()):
        f.write(f"{ids[s]}\t{title(s)}\t{ids[t]}\t{title(t)}\n")
print("ok", m, "lignes")
