# Analyse des résultats

Chiffres obtenus sur le jeu Docker (900 000 événements). Les requêtes Hive
correspondantes sont dans `hive/queries/` et leurs résultats dans `hive/resultats/`.

## 1. Indicateurs opérationnels

| Indicateur | prod | preprod |
|---|---|---|
| Événements | 675 101 | 224 899 |
| Erreurs serveur (5xx) | 7,96 % | 7,96 % |
| Erreurs de la demande (4xx) | 12,11 % | 12,03 % |
| Appels plus lents que le SLA | 29,73 % | 29,53 % |

- **Applications les plus en erreur** (q02) : `ticketing-api` (8,40 %),
  `payment-api` (8,28 %), `datalake-ingest` et `billing-worker` (8,08 %). La moins
  touchée est `mobile-backend` (7,56 %) : **moins d'un point d'écart** entre toutes les applications.
- **SLA** (q03) : environ 30 % d'appels hors délai pour toutes les applications,
  quelle que soit leur criticité.
- **Disponibilité** (table `processed_daily_app_metrics`) : entre 89 % et 94 % par jour, pour un objectif de 99 %
  ou 99,5 %. **L'objectif n'est jamais atteint**, ce qui est mécanique avec environ
  8 % d'erreurs serveur en continu.

## 2. Incidents

Une heure de production devient un incident si l'application a reçu au moins
15 appels et a eu au moins 25 % d'erreurs serveur ou 55 % d'appels hors SLA.

- **291 incidents** sur 90 jours, soit environ 3 par jour.
- Déclencheurs : 135 sur les erreurs, 135 sur la lenteur, 21 sur les deux.
- **63 CRITIQUES** (applications de criticité `critical`) : Risk 26, Identity 21, Payments 16.
- Équipes les plus concernées : Data Platform (60), Support et Risk (50 chacune).

## 3. Qualité des données : trois constats

**a) Aucune ligne invalide** : 0 rejet sur 900 000 lignes. Les règles sont
montrées sur le jeu de démonstration (`demo/`).

**b) Seulement 31 journées différentes sur 90** (constaté pendant l'exploration
des données, en comparant les indicateurs jour par jour) :
- le 01/12 est identique au 01/01, au 11/01 et au 01/02 ;
- les 10 premiers jours de décembre sont recopiés 3 fois, du 11 au 21 deux fois,
  du 22 au 28 une fois ;
- seuls les 29, 30 et 31 décembre sont uniques.

Les identifiants (`event_id`) ont été régénérés, donc un contrôle de doublons sur
`event_id` ne le voit pas. Conséquence : les mêmes incidents réapparaissent à
l'identique à plusieurs dates.

**c) 428 554 événements (47,6 %) citent une version déployée après eux**
(constaté pendant l'exploration, en comparant `event_ts` à `deployed_at`). Les 48 déploiements datent du 05/01 au 20/01/2026, alors que les logs
commencent le 01/12/2025 : la version semble attribuée au hasard.

Enfin, environ la moitié des réponses en erreur n'ont pas de `error_code` :
ce champ n'est pas fiable pour classer les incidents.

## 4. Interprétation

- La chaîne fonctionne de bout en bout, et l'exploration des données a révélé
  des défauts que les seuls indicateurs n'auraient pas montrés.
- Les indicateurs sont presque identiques d'une application à l'autre, ce qui est
  typique de données générées artificiellement. Sur des données réelles, la même
  chaîne ferait ressortir les applications et les équipes à problème.
