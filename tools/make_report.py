"""
Transforme les metrics.json produits par pagerank.py en sections Markdown
prêtes à coller dans le README.

Usage :
  python tools/make_report.py results/full-2nodes/metrics.json results/full-4nodes/metrics.json \
      results/full-6nodes/metrics.json > results/report_full.md
Le premier fichier sert pour les top 20 et le plan (les résultats sont identiques
d'un cluster à l'autre, seuls les temps changent).
"""
import json
import statistics
import sys


def load(p):
    with open(p) as f:
        return json.load(f)


def fmt_top(rows, col, extra=None):
    head = f"| # | Page | id | {col} |" + (" PPR | PR |" if extra else "")
    sep = "|---|---|---|---|" + ("---|---|" if extra else "")
    out = [head, sep]
    for i, r in enumerate(rows, 1):
        title = (r.get("title") or "?").replace("_", " ").replace("|", "\\|")
        line = f"| {i} | {title} | {r['id']} | {r[col]:.4g} |"
        if extra:
            line += f" {r['ppr']:.3g} | {r['pr']:.3g} |"
        out.append(line)
    return "\n".join(out)


def main(paths):
    ms = [load(p) for p in paths]
    m0 = ms[0]
    print(f"Graphe : N = {m0['N']:,} pages, {m0['links']:,} liens ; "
          f"P = {m0['partitions']} partitions ; deg+(Nantes) = {m0['source_out_degree']}\n")

    print("### Temps d'exécution\n")
    print("| Cluster | Cœurs exécuteurs | Préparation (s) | PR : moy./itération (s) | PR : 20 it. (s) "
          "| PPR : moy./itération (s) | PPR : 20 it. (s) |")
    print("|---|---|---|---|---|---|---|")
    for m in ms:
        pr, ppr = m.get("pr", {}).get("iterations", []), m.get("ppr", {}).get("iterations", [])
        f = lambda xs: (f"{statistics.mean(xs):.2f}", f"{sum(xs):.1f}") if xs else ("–", "–")
        a, b = f(pr)
        c, d = f(ppr)
        print(f"| {m['label']} | {m['executors_cores']} | {m['prepare_seconds']:.1f} | {a} | {b} | {c} | {d} |")
    print("\n(moyenne par itération = moyenne des 20 itérations, chacune incluant le "
          "localCheckpoint et la vérification de la somme.)\n")

    print("### Vérification de la somme des rangs\n")
    for k in ("pr", "ppr"):
        if k in m0:
            s = m0[k]["sums"]
            print(f"- {k.upper()} : min = {min(s):.12f}, max = {max(s):.12f} sur r0 + 20 itérations")
    print()

    if "top20_pr" in m0:
        print("### Top 20 PageRank\n")
        print(fmt_top(m0["top20_pr"], "r"))
        print()
    if "top20_ppr" in m0:
        print("### Top 20 PPR depuis Nantes\n")
        print(fmt_top(m0["top20_ppr"], "r"))
        print()
    if "top20_ratio" in m0:
        print(f"### Top 20 du rapport PPR/PR (seuil PPR ≥ {m0['ratio_threshold']:.3g}, "
              f"{m0['ratio_kept_pages']} pages gardées, {100 * m0['ratio_kept_ppr_mass']:.1f} % "
              f"de la masse PPR)\n")
        print(fmt_top(m0["top20_ratio"], "ratio", extra=True))
        print("\nSensibilité au seuil (titres du top 20) :\n")
        for name, titles in m0["top20_ratio_sensitivity"].items():
            print(f"- {name} : " + ", ".join((t or "?").replace("_", " ") for t in titles[:10]) + " …")
        print()

    k = "pr" if "pr" in m0 else "ppr"
    print(f"### Plan d'exécution d'une itération ({k.upper()}, itération 2) : "
          f"{m0[k]['exchanges_in_iteration']} Exchange\n")
    print("```")
    print(m0[k]["explain_formatted"].split("\n\n\n")[0])
    print("```")


if __name__ == "__main__":
    main(sys.argv[1:])
