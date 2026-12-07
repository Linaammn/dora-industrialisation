# Démonstration des rejets

Les vraies données ne contiennent aucune ligne invalide. Ce dossier contient donc un
petit jeu de données **volontairement abîmé**, pour montrer comment le programme Spark
écarte les mauvaises lignes.

`datalake_sale/` a la même organisation que le vrai `datalake/` : les 6 référentiels,
et un seul jour de logs (le 01/03/2026) de 8 lignes.

| Ligne | Problème | Ce que fait Spark |
|---|---|---|
| `evt-01` | aucun | ligne gardée |
| `evt-02` | `status_code` vaut `abc` au lieu d'un nombre | rejet `LIGNE_ILLISIBLE` |
| `evt-03` | ligne coupée (4 colonnes au lieu de 30) | rejet `LIGNE_ILLISIBLE` |
| `evt-04` | `app_id` vide | rejet `CHAMP_OBLIGATOIRE_VIDE` |
| `evt-05` | temps de réponse négatif | rejet `VALEUR_INVALIDE` |
| `evt-06` | environnement `staging` (seuls `prod` et `preprod` existent) | rejet `VALEUR_INVALIDE` |
| `evt-07` | application `ghost-app` absente du référentiel | rejet `APPLICATION_INCONNUE` |
| `evt-08` | aucun (une erreur 500 normale) | ligne gardée |

## Lancer la démonstration

Dans le conteneur, depuis le dossier du projet. Les données vont dans un dossier HDFS
séparé : le vrai Data Lake n'est pas touché.

```bash
hdfs dfs -mkdir -p /user/hadoop/datalake_demo
hdfs dfs -put demo/datalake_sale/raw demo/datalake_sale/reference /user/hadoop/datalake_demo/
spark-submit --master yarn --num-executors 1 --executor-memory 768m --driver-memory 768m \
  spark/dora_pipeline.py /user/hadoop/datalake_demo 2>&1 | grep '\[dora\]'
```

Résultat attendu : **8 lignes lues, 2 valides, 6 rejetées**, avec le nombre de rejets
par motif. Les lignes rejetées sont enregistrées dans `/user/hadoop/datalake_demo/audit/rejects`.
