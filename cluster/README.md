# Lancer le projet sur le cluster de l'école

Le projet tourne sur le cluster Hadoop du cours (Scaleway), et pas seulement dans
Docker. On se connecte à la **gateway** `efrei.big-data-ing.fr` : HDFS, YARN,
Spark, Hive et HBase y sont déjà installés et répartis sur plusieurs machines
(1 master, 3 workers, réplication HDFS ×3).

Tout se fait avec un seul script, [`lancer_cluster.sh`](lancer_cluster.sh), qui
reprend les étapes de la section 7 du README principal.

## Ce qui change par rapport à Docker

Le cluster est **partagé** par toute la promo. Il faut donc que nos noms ne
gênent pas ceux des autres groupes : la base Hive et le namespace HBase portent
les prénoms du groupe (Adèle, Anis, Lina). Les données HDFS sont dans l'espace du
compte qui lance le script, comme le demande l'énoncé (`/user/<identifiant>/datalake`).

| | Docker | Cluster |
|---|---|---|
| Data Lake HDFS | `/user/hadoop/datalake` | `/user/<compte>/datalake` (quota 5 Go) |
| Base Hive | `dora` | `dora_adele_anis_lina` |
| Namespace HBase | `dora` | `dora_adele_anis_lina` |
| Spark | 1 exécuteur, conteneur unique | YARN mode cluster, file `students`, 2 exécuteurs sur les workers |
| Sortie Spark | affichée dans le terminal | récupérée avec `yarn logs` (driver sur un worker) |

Les scripts `hive/` et `hbase/` d'origine ne sont pas modifiés : le script en écrit
une copie adaptée dans `build/cluster/` (non versionné) et lance cette copie.

## Pas à pas

**1. Se connecter à la gateway** (Windows : PowerShell ; Mac/Linux : terminal)

```bash
ssh -i ~/.ssh/m2-hadoop-student <compte>@efrei.big-data-ing.fr
```

**2. Récupérer le projet sur la gateway**

```bash
git clone https://github.com/<organisation>/dora-industrialisation.git
cd dora-industrialisation
```

**3. Vérifier que les services répondent**

```bash
bash cluster/lancer_cluster.sh verifier
```

**4. Charger les données dans HDFS** (une seule fois). Sans autre indication, le
script récupère le `datalake/` fourni dans le dépôt du cours. Si l'enseignant a
déposé un jeu de données plus gros sur le cluster, indiquer son emplacement :

```bash
bash cluster/lancer_cluster.sh donnees
# ou : SOURCE=hdfs:///datalake bash cluster/lancer_cluster.sh donnees
```

**5. Lancer la chaîne complète**

```bash
bash cluster/lancer_cluster.sh spark      # ~1-2 min
bash cluster/lancer_cluster.sh hive
bash cluster/lancer_cluster.sh requetes   # ~5 min, résultats dans hive/resultats_cluster/
bash cluster/lancer_cluster.sh hbase
bash cluster/lancer_cluster.sh consulter  # résultats dans hbase/resultats_cluster.txt
```

ou tout d'un coup : `bash cluster/lancer_cluster.sh tout`.

**6. Montrer les rejets** : `bash cluster/lancer_cluster.sh demo`.

**Repartir de zéro** (les zones `raw` et `reference` sont gardées) :
`bash cluster/lancer_cluster.sh nettoyer`.

## Suivre les traitements

| Interface | Adresse |
|---|---|
| YARN (jobs Spark, Hive, ImportTsv) | http://efrei.big-data-ing.fr:8088 |
| Spark History Server | http://efrei.big-data-ing.fr:18080 |
| NameNode (fichiers HDFS, blocs répliqués) | http://efrei.big-data-ing.fr:9870 |
| HBase Master (régions des tables) | http://efrei.big-data-ing.fr:16010 |

## Pendant la démonstration

Pour voir la sortie de Spark en direct dans le terminal, lancer en mode client
(le driver tourne alors sur la gateway, à réserver aux démonstrations courtes) :

```bash
MODE=client bash cluster/lancer_cluster.sh spark
```

Commandes interactives utiles :

```bash
hdfs dfs -ls /user/$USER/datalake
beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n $USER
hbase shell
```
