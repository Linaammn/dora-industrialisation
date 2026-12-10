# HBase

HBase sert aux **consultations rapides** : retrouver tout de suite une information
précise grâce à sa clé (la **RowKey**). On n'y met pas toutes les données
(900 000 événements), seulement ce qui sert à ces consultations, soit environ
17 000 lignes.

| Fichier | Rôle |
|---|---|
| `export_hbase.py` | programme Spark qui prépare 3 fichiers CSV à partir des résultats de Spark |
| `01_creer_tables.hbase` | crée le namespace `dora` et les 3 tables |
| `02_requetes.hbase` | exemples de consultations (`get` et `scan`) |

## Les 3 tables

| Table | Question | RowKey | Famille | Lignes |
|---|---|---|---|---|
| `dora:incidents` | retrouver un incident par son identifiant | `INC-2026010717-crm-sync` | `info` | 291 |
| `dora:app_status` | dernier statut connu d'une application | `payment-api` | `statut` (90 versions) | 12 lignes × 90 versions |
| `dora:sla_recent` | derniers dépassements de SLA d'une application | `payment-api#<temps inversé>#<request_id>` | `appel` | ~15 700 |

- **`incidents`** : la RowKey est l'identifiant de l'incident, donc un `get` le
  retrouve directement. La colonne `info:hdfs_path` donne le dossier HDFS des
  événements du jour, pour aller voir le détail.
- **`app_status`** : une seule ligne par application, mise à jour chaque jour.
  HBase garde les 90 versions et renvoie la plus récente par défaut.
- **`sla_recent`** : seulement la production et les 7 derniers jours. Le temps
  inversé (`9999999999 - heure de l'appel en secondes`) range les appels du plus
  récent au plus ancien, donc un `scan` sur `payment-api#` donne directement les
  derniers dépassements.

Les commandes de chargement (`ImportTsv`) sont dans le README principal.
