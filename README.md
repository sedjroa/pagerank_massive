# PageRank et PageRank personnalisé sur Wikipedia avec PySpark DataFrame

**Large Scale Data Management, Pascal Molli, 2026-2027**

**Groupe :** Sèdjro Amos GANDONOU ****

Deux calculs sur le graphe des liens de Wikipedia en anglais (WikiLinkGraphs, 1er mars 2018), écrits uniquement avec les DataFrame PySpark (pas de RDD, pas de GraphFrames) :

1. le **PageRank** classique : quelle est l'entité au centre de Wikipedia ?
2. le **PageRank personnalisé (PPR) depuis Nantes** (id 67453) : à quoi ressemble Wikipedia vu depuis Nantes ?

> Les sections marquées **⟨à remplir⟩** se complètent automatiquement après l'exécution sur Dataproc : `bash scripts/dataproc/collect.sh` produit `results/report_full.md`, `results/report_sample10.md` et `results/report_2008.md`, à coller ici.

---

## 1. Réponses rapides

| Question | Réponse |
|---|---|
| Entité au centre de Wikipedia (n°1 du PageRank 2018) | ⟨à remplir⟩ |
| Page la plus « nantaise » (n°1 du rapport PPR/PR hors Nantes) | ⟨à remplir⟩ |
| Somme des rangs après chaque itération | 1 à 10⁻¹² près pour PR et PPR (vérifiée à chaque itération, voir §5) |
| Nombre de shuffles (Exchange) par itération | **1**, le `groupBy(dst)` des contributions (preuve au §6) |
| Coupure de la lignée | `localCheckpoint(eager=True)` à chaque itération, qui conserve le partitionnement |

---

## 2. Algorithme

Pour chaque page *p*, à chaque itération :

```
r(p) ← (1 − d)·v(p) + d·( Σ_{u→p} r(u)/deg(u) + v(p)·D )
```

- d = 0,85 ; deg(u) = nombre de liens sortants de u ;
- D = somme des rangs des pages sans lien sortant (*dangling*). Ce rang n'est pas perdu : il est redistribué selon v ;
- PageRank : v(p) = 1/N, N = nombre de pages (sources **et** cibles de liens) ;
- PPR depuis Nantes : v(Nantes) = 1, v(p) = 0 ailleurs ;
- on part de r = v et on fait 20 itérations.

Implantation (`src/pagerank.py`), une itération :

```python
contrib = (ranks.join(links, ranks.id == links.src)        # co-partitionnée : pas de shuffle
                .groupBy("dst").agg(sum(r * w).alias("c")))  # LE shuffle de l'itération
new = (vertices.join(contrib, vertices.id == contrib.dst, "left")   # co-partitionnée
               .select("id", "dangling",
                       ((1-d)*v + d*(coalesce(c, 0) + v*D)).alias("r")))
new = new.localCheckpoint(eager=True)                       # coupe la lignée
s, D = new.agg(sum(r), sum(r si dangling))                  # contrôle Σr = 1 et D pour l'itération suivante
```

- `links(src, dst, w = 1/deg(src))` porte directement le poids de chaque lien : pas de jointure avec la table des degrés à chaque itération.
- `vertices(id, dangling)` contient les N pages : une page sans lien entrant garde bien son terme (1 − d)·v(p) + d·v(p)·D (jointure externe gauche).
- v n'est pas stocké : c'est une expression (`lit(1/N)` ou `when(id == 67453, 1).otherwise(0)`).
- D est un scalaire calculé sur les rangs déjà matérialisés, en même temps que la vérification Σr = 1. C'est une agrégation globale d'une ligne par partition, pas un shuffle des données.

### Validation sur de petits graphes (`tests/test_small_graph.py`)

On compare avec `networkx.pagerank`, qui redistribue lui aussi le rang des pages sans lien sortant selon le vecteur de personnalisation (paramètre `personalization={source: 1}` pour le PPR). Comme networkx itère jusqu'à convergence, on compare notre résultat après 100 itérations. On vérifie aussi nos 20 itérations contre une implantation numpy directe de la formule.

```
Comparaison avec networkx.pagerank :
  jouet (dangling)             pr   N=    6  |20 it - numpy|=5.6e-17  |100 it - networkx|=6.8e-15  top10 identique=True  Exchange/itération=1
  jouet (dangling)             ppr  N=    6  |20 it - numpy|=0.0e+00  |100 it - networkx|=1.1e-14  top10 identique=True  Exchange/itération=1
  aléatoire G(300, 0.02)       pr   N=  300  |20 it - numpy|=3.5e-18  |100 it - networkx|=1.6e-14  top10 identique=True  Exchange/itération=1
  aléatoire G(300, 0.02)       ppr  N=  300  |20 it - numpy|=3.5e-18  |100 it - networkx|=9.3e-15  top10 identique=True  Exchange/itération=1
  sans échelle (2000 pages)    pr   N= 2000  |20 it - numpy|=7.5e-16  |100 it - networkx|=3.2e-13  top10 identique=True  Exchange/itération=1
  sans échelle (2000 pages)    ppr  N= 2000  |20 it - numpy|=1.7e-16  |100 it - networkx|=2.5e-12  top10 identique=True  Exchange/itération=1
OK : tous les tests passent.
```

Testé avec Spark 3.5.3 (version de Dataproc 2.2) et Spark 4.0.1.

---

## 3. Données et piège du `.gz`

Fichier : `enwiki.wikilink_graph.2018-03-01.csv.gz` (2,4 Go), TSV avec en-tête, colonnes `page_id_from, page_title_from, page_id_to, page_title_to`.

**Problème :** gzip n'est pas découpable. Spark lit le fichier avec **une seule tâche**, donc un seul cœur, quelle que soit la taille du cluster (`input_partitions_read = 1` dans `_prepare_stats`).

**Solution (`src/prepare.py`) :** on paie cette lecture séquentielle **une seule fois**.
1. lecture du `.gz`, puis `repartition(48)` immédiatement : seule la décompression reste sur un cœur ;
2. on ne garde que les entiers `(src, dst)` (dédoublonnés) pour les arcs, plus une petite table `(id, title)` pour afficher les résultats ;
3. écriture en **Parquet** (colonnaire, compressé en Snappy par blocs, donc découpable) en 48 fichiers.

Toutes les exécutions suivantes (PR, PPR, 2/4/6 nœuds, 10 % ou 100 %) lisent ce Parquet en parallèle, avec tous les cœurs. Le temps de conversion est mesuré à part (§7) : c'est un coût unique, qui ne fait pas partie de la préparation de chaque calcul.

Autre possibilité : décompresser en flux vers GCS (`gsutil cat x.csv.gz | gunzip | gsutil cp - x.tsv`), puis lire le TSV non compressé, qui est découpable. Le Parquet reste meilleur : environ 10 fois plus petit, typé, et on ne lit que les colonnes utiles.

**Échantillon 10 % :** `prepare.py --sample 0.1` tire 10 % des liens au hasard (graine fixe). On a d'abord validé toute la chaîne sur cet échantillon avant de passer au graphe complet.

---

## 4. Partitionnement : éviter le shuffle de la jointure liens/rangs

Les DataFrame n'ont pas de `partitionBy` comme les RDD (article NSDI, §3.2.2 : co-partitionner `links` et `ranks` pour que la jointure soit locale). Mais le planificateur de Spark SQL suit pour chaque opérateur une propriété `outputPartitioning` et n'ajoute un `Exchange` que si elle ne satisfait pas ce que demande la jointure. On s'en sert ainsi :

| Table | Construction | Partitionnement |
|---|---|---|
| `links(src, dst, w)` | `repartition(P, "src").sortWithinPartitions("src")`, matérialisée une fois | `hashpartitioning(src, P)` |
| `vertices(id, dangling)` | `repartition(P, "id").sortWithinPartitions("id")`, matérialisée une fois | `hashpartitioning(id, P)` |
| `contrib(dst, c)` | sortie du `groupBy("dst")`, avec `spark.sql.shuffle.partitions = P` | `hashpartitioning(dst, P)` |
| `ranks(id, dangling, r)` | sortie de `vertices ⟕ contrib` | `hashpartitioning(id, P)` |

Même fonction de hachage (Murmur3) et même nombre de partitions P partout : la partition *i* de `ranks` contient exactement les pages dont les liens sortants sont dans la partition *i* de `links`. Les deux jointures de l'itération sont donc locales, et il ne reste qu'**un seul shuffle par itération**, celui du regroupement des contributions par page de destination (inévitable : les contributions partent de `src` et doivent arriver à `dst`).

### Couper la lignée sans perdre le partitionnement

En DataFrame, le plan logique s'allonge à chaque itération : à l'itération 20, Spark devrait optimiser 20 jointures imbriquées. On coupe la lignée avec **`localCheckpoint(eager=True)`** : les rangs sont matérialisés dans les exécuteurs et le plan est remplacé par un `LogicalRDD` (affiché `Scan ExistingRDD`) qui **conserve `outputPartitioning` et `outputOrdering`** du plan physique. On le voit dans le plan (§6) : `Scan ExistingRDD ... hashpartitioning(id, P), [id ASC]`.

- `cache()` ne coupe pas la lignée du plan logique (le plan s'allonge quand même) ;
- `checkpoint()` (version fiable, sur HDFS/GCS) conserve aussi le partitionnement mais écrit sur disque à chaque itération. Elle est disponible avec `--checkpoint reliable`. `localCheckpoint` n'est pas tolérant aux pannes (perte d'un exécuteur = recalcul impossible), ce qui est acceptable pour 20 itérations sur un cluster dédié.
- `links` et `vertices` sont eux aussi matérialisés par `localCheckpoint` : leur plan de construction (avec ses shuffles, exécutés une seule fois pendant la préparation) n'apparaît plus dans le plan de l'itération.

### Trois pièges rencontrés (et vérifiés)

1. **AQE casse le co-partitionnement.** Avec `spark.sql.adaptive.enabled=true`, AQE regroupe les partitions des shuffles (`coalescePartitions`) pendant la préparation : `links` et `vertices` n'ont plus P partitions et Spark rajoute des Exchange. Même code, même graphe : **4 Exchange par itération au lieu de 1** (`docs/explain_iteration_AQE_on_local.txt`). On désactive donc AQE.
2. **Broadcast.** Sur un petit graphe, Spark diffuserait une des tables (`BroadcastExchange`) et le plan ne serait pas le même qu'à grande échelle. On le désactive (`spark.sql.autoBroadcastJoinThreshold=-1`).
3. **Un `cast` inutile suffit à perdre le partitionnement.** Un `select(col("src").cast("int"))` sur une colonne déjà entière crée un nouvel attribut `src#2` alors que le partitionnement mémorisé par le checkpoint porte sur `src#0` : Spark ne reconnaît plus `hashpartitioning(src)` et rajoute un Exchange sur `links` à chaque itération. Le code ne caste plus que si le type est différent, et `pagerank.py` compte les Exchange du plan à l'itération 2 et affiche une alerte s'il y en a plus d'un.

Effet mesuré (graphe synthétique de 10 M liens, `local[4]`) : 3,4 s par itération avec le shuffle parasite de `links`, **2,4 s** sans.

---

## 5. Seuil pour le rapport PPR/PR

Le PPR brut est dominé par les pages centrales de tout Wikipedia. Le rapport PPR(p)/PR(p) fait ressortir ce qui est propre à Nantes, mais il est instable pour les pages presque jamais visitées : une page obscure (PR proche du minimum (1 − d)/N) qui reçoit un seul lien d'un voisin de Nantes obtient un rapport énorme sans être représentative.

**Seuil choisi : PPR(p) ≥ τ = d·(1 − d) / deg⁺(Nantes).**

Justification par la formule : grâce à la téléportation, r(Nantes) ≥ 1 − d dès la première itération. Donc toute page *liée directement depuis l'article Nantes* reçoit au moins d·(1 − d)/deg⁺(Nantes). τ est le PPR du voisin direct « le moins favorisé ». On garde toutes les pages au moins aussi visitées depuis Nantes qu'un lien direct de l'article, et on écarte celles qu'on n'atteint que par de longs chemins dilués, où le rapport est surtout du bruit.

- deg⁺(Nantes) = ⟨à remplir⟩ → τ = ⟨à remplir⟩
- pages gardées : ⟨à remplir⟩, soit ⟨à remplir⟩ % de la masse PPR
- sensibilité : `metrics.json` donne aussi le top 20 sans seuil, avec τ/10 et avec 10·τ (voir `results/report_full.md`). ⟨commenter : sans seuil, le haut du classement est rempli de pages obscures ; avec 10·τ, il ne reste que des pages déjà connues⟩

---

## 6. Plan d'exécution d'une itération (preuve)

Plan physique de l'itération 2 (la première qui lit des rangs issus d'un checkpoint), obtenu avec `explain(mode="formatted")` et sauvegardé dans `metrics.json`. Ci-dessous, la version locale (graphe synthétique, P = 16), identique à la version cluster à P près. ⟨Remplacer par le plan de `results/report_full.md`, P = 48⟩

```
== Physical Plan ==
* Project (14)
+- * SortMergeJoin LeftOuter (13)              ← vertices ⟕ contrib : pas d'Exchange
   :- * Scan ExistingRDD (1)                   ← vertices  hashpartitioning(id, 16), [id ASC]
   +- * Sort (12)
      +- * HashAggregate (11)                  ← somme finale par dst
         +- Exchange (10)                      ← LE SEUL SHUFFLE : hashpartitioning(dst, 16)
            +- * HashAggregate (9)             ← somme partielle locale (combiner)
               +- * Project (8)
                  +- * SortMergeJoin Inner (7) ← ranks ⋈ links : pas d'Exchange, pas de Sort
                     :- * Project (4)
                     :  +- * Filter (3)
                     :     +- * Scan ExistingRDD (2)   ← ranks (checkpoint) hashpartitioning(id, 16), [id ASC]
                     +- * Filter (6)
                        +- * Scan ExistingRDD (5)      ← links hashpartitioning(src, 16), [src ASC]
```

Version complète avec les détails de chaque nœud : `docs/explain_iteration_synthetic_local.txt` (et `_extended.txt`). Contre-exemple avec AQE : `docs/explain_iteration_AQE_on_local.txt`.

Le seul `Exchange` est `hashpartitioning(dst, P)`, celui du regroupement des contributions. La jointure liens/rangs (7) n'a ni Exchange ni même Sort : les deux côtés sont déjà partitionnés et triés sur la clé.

⟨Optionnel : ajouter une capture de l'onglet SQL de la Spark UI (Dataproc → Interfaces web → Spark History Server) montrant un seul Exchange par itération.⟩

---

## 7. Clusters et temps d'exécution

**Matériel identique par nœud** (sinon les résultats ne sont pas comparables) : Google Cloud Dataproc, image 2.2 (Spark 3.5), workers `n2-standard-4` (4 vCPU, 16 Go), maître `n2-standard-4`.

| Configuration | Workers | vCPU workers | vCPU total (avec maître) |
|---|---|---|---|
| 2 nœuds | 2 × n2-standard-4 | 8 | 12 |
| 4 nœuds | 4 × n2-standard-4 | 16 | 20 |
| 6 nœuds | 6 × n2-standard-4 | 24 | 28 ≤ 32 |

Paramètres Spark : un exécuteur de 4 cœurs par worker (9 Go + 1 Go d'overhead), allocation dynamique coupée, AQE coupée, broadcast coupé, **P = 48 partitions pour toutes les tailles** (même travail ; 48 est un multiple de 8, 16 et 24 cœurs, donc pas de dernière vague de tâches incomplète).

Conversion unique `.gz` → Parquet (1 cœur pour la lecture du `.gz`) : ⟨à remplir depuis `results/prepare_full.json`⟩ s.

### Graphe complet 2018 (N = ⟨à remplir⟩ pages, ⟨à remplir⟩ liens)

| Cluster | Préparation (s) | PR : moy./itération (s) | PR : 20 it. (s) | PPR : moy./itération (s) | PPR : 20 it. (s) |
|---|---|---|---|---|---|
| 2 nœuds | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| 4 nœuds | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| 6 nœuds | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ | ⟨⟩ |

*Préparation* = lecture du Parquet + calcul des degrés + construction et partitionnement de `links` et `vertices` (matérialisés). *Itération* = jointure + shuffle + nouveaux rangs + checkpoint + contrôle de la somme.

### Échantillon 10 %

| Cluster | Préparation (s) | PR : moy./itération (s) | PPR : moy./itération (s) |
|---|---|---|---|
| 2 nœuds | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| 4 nœuds | ⟨⟩ | ⟨⟩ | ⟨⟩ |
| 6 nœuds | ⟨⟩ | ⟨⟩ | ⟨⟩ |

⟨Commentaire : accélération 2→4→6 nœuds (idéal ×2 puis ×3). PR et PPR ont le même coût par itération : même jointure, même shuffle, seul v change. Limites attendues : le shuffle croît avec le nombre de nœuds (plus de trafic réseau), et le driver plus les petits jobs de contrôle (somme, D) pèsent un temps fixe par itération.⟩

---

## 8. Résultats

### Top 20 PageRank : le centre de Wikipedia

⟨coller la table « Top 20 PageRank » de `results/report_full.md`⟩

### Top 20 PPR depuis Nantes

⟨coller la table⟩

### Top 20 du rapport PPR/PR (seuil τ, §5)

⟨coller la table⟩

### Commentaire des différences

⟨À rédiger avec les vrais résultats. Points à couvrir :
- PR : des pays et entités-pivots très citées, typiquement les États-Unis en tête, puis de grands pays, des villes et des notions générales. On constate ce qui est vraiment sorti.
- PPR brut : Nantes en tête (au moins 1 − d = 0,15 de la masse par la téléportation), puis ses voisins directs, mais très vite les mêmes pages centrales que le PR (France, Europe, United States…) : le surfeur qui part de Nantes tombe vite dans le cœur du graphe.
- Rapport PPR/PR : fait disparaître les pages centrales et fait ressortir le voisinage propre à Nantes (Loire-Atlantique, Pays de la Loire, FC Nantes, Saint-Nazaire, communes de la métropole, personnalités, monuments…).⟩

---

## 9. Bonus : 2008 contre 2018

Mêmes calculs sur `enwiki.wikilink_graph.2008-03-01.csv.gz` (6 nœuds) : `results/report_2008.md`.

⟨comparer les top 20 PR et PPR/PR des deux années : le centre a-t-il changé ? le voisinage de Nantes s'est-il enrichi ? Penser à vérifier que l'id 67453 est bien Nantes en 2008 aussi (les id de page sont stables).⟩

---

## 10. Reproduire

```bash
# Tests locaux (pip install pyspark networkx scipy)
python tests/test_small_graph.py

# Test de toute la chaîne en local sur un faux graphe au même format
python tools/make_synthetic.py /tmp/synth.csv.gz --nodes 1000000 --avg-degree 10
spark-submit src/prepare.py  --input /tmp/synth.csv.gz --output /tmp/synth-pq --files 16
spark-submit src/pagerank.py --data /tmp/synth-pq --out /tmp/synth-res --partitions 16 --master "local[4]"

# Dataproc : éditer scripts/dataproc/config.sh (projet, région, bucket), puis
bash scripts/dataproc/00_data.sh      # Zenodo → GCS, une fois (depuis Cloud Shell)
bash scripts/dataproc/run_all.sh      # crée/supprime les clusters 2, 4, 6 nœuds ; 10 % puis 100 % ; bonus 2008
bash scripts/dataproc/collect.sh      # rapatrie les métriques → results/report_*.md
```

Arborescence :

```
src/prepare.py             .gz → Parquet (une fois), option --sample
src/pagerank.py            PR + PPR + rapport, temps, plan, métriques JSON
tests/test_small_graph.py  validation contre networkx
tools/make_synthetic.py    faux graphe au format WikiLinkGraphs
tools/make_report.py       metrics.json → tableaux Markdown
scripts/dataproc/          création des clusters, soumission des jobs, collecte
docs/                      plans d'exécution, sortie des tests
results/                   métriques et rapports
```

## Références

Brin & Page 1998 ; Page, Brin, Motwani, Winograd 1999 ; Haveliwala 2002 ; Gleich 2015 ; Zaharia et al., NSDI 2012 (co-partitionnement de PageRank, §3.2.2) ; Armbrust et al., SIGMOD 2015 ; Consonni, Laniado, Montresor, ICWSM 2019 (WikiLinkGraphs, doi:10.5281/zenodo.2539424).
