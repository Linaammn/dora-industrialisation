# Analyse des résultats (jeu Docker, 900 000 événements)

Chiffres issus de l'exécution de référence du pipeline. Les requêtes Hive
correspondantes sont dans `hive/queries/`.

## 1. Qualité des données : trois constats

**a) Aucune ligne invalide.** Les 900 000 lignes passent les 9 règles bloquantes.
Le jeu est donc propre sur la forme. Les règles sont démontrées sur un jeu
corrompu séparé (`scripts/30_demo_rejets.sh`).

**b) Seulement 31 journées distinctes sur 90** (`audit_replayed_days`, requête q07).
Les 59 autres journées sont des copies exactes d'une journée antérieure. Seuls
`event_id` et la date ont été régénérés : mêmes heures, mêmes `trace_id`,
`session_id`, temps de réponse et codes HTTP.

| Journée d'origine | Copies |
|---|---|
| 01/12 | 01/01, 11/01, 01/02 |
| 02/12 – 10/12 | même schéma (3 copies chacune) |
| 11/12 – 21/12 | 2 copies (21/01… et 11/02…) |
| 22/12 – 28/12 | 1 copie (22/02…) |
| 29/12 – 31/12 | aucune |

Conséquences :
- le contrôle `DUPLICATE_EVENT_ID` ne peut pas le voir, puisque les identifiants sont uniques ;
- les mêmes incidents réapparaissent à l'identique à plusieurs dates. Par exemple,
  `crm-sync` le 07/12, le 07/01, le 17/01 et le 07/02 à 17 h, avec exactement 27
  appels, 33 % d'erreurs et un p95 de 8 321 ms ;
- les moyennes sur la période donnent plus de poids aux journées recopiées.

**c) 47,6 % des événements citent un déploiement daté après l'événement**
(`DEPLOYMENT_AFTER_EVENT`). Les 48 déploiements datent du 05/01 au 20/01/2026,
alors que les logs commencent le 01/12/2025. Le déploiement d'un événement
semble donc avoir été tiré au hasard, sans tenir compte de sa date. Les analyses
par version (`processed_deployment_metrics`) sont à interpréter avec prudence.

Enfin, **89 761 réponses en erreur (4xx/5xx) n'ont pas d'`error_code`**, soit
environ la moitié des erreurs : le code d'erreur n'est pas une source fiable pour
classer les incidents.

## 2. Indicateurs opérationnels

| Indicateur | prod | preprod |
|---|---|---|
| Événements | 675 101 | 224 899 |
| Erreurs serveur (5xx) | 7,96 % | 7,96 % |
| Erreurs client (4xx) | 12,11 % | 12,03 % |
| Appels hors SLA | 29,73 % | 29,53 % |

- **Applications les plus en erreur** (q02) : `ticketing-api` (8,40 % de 5xx),
  `payment-api` (8,28 %), `datalake-ingest` et `billing-worker` (8,08 %). L'écart
  entre la meilleure et la pire application est inférieur à 1 point :
  **aucune application ne se distingue vraiment**.
- **SLA** (q03) : environ 30 % d'appels hors SLA pour **toutes** les criticités
  (critical 29,7 %, high 29,9 %, medium 29,6 %, low 29,9 %). Le temps de réponse
  semble généré proportionnellement au SLA de chaque application.
- **Disponibilité** (q03 b) : entre 89 % et 94 % par jour, pour un objectif
  contractuel de 99 % ou 99,5 %. **L'objectif n'est jamais atteint, pour aucune
  application et aucun jour.** Avec environ 8 % de 5xx en continu, c'est mécanique.
- **Latence** : 70 % des appels sont dans le SLA, 22 % entre 1 et 2 fois le SLA,
  et 7 % au-delà de 2 fois le SLA.

## 3. Incidents

Une fenêtre d'une heure en production devient un incident si elle compte au moins
15 appels et au moins 25 % d'erreurs 5xx ou 55 % d'appels hors SLA.

- **291 incidents** sur 90 jours (environ 3 par jour), dont **65 CRITICAL**.
- Déclencheurs : 135 sur le taux d'erreur, 135 sur la latence, 21 sur les deux.
- Applications les plus touchées : `crm-sync` et `datalake-ingest` (34 chacune),
  `notification-api` (30).
- Les incidents CRITICAL se concentrent chez Risk (26), Identity (21) et
  Payments (16), parce que ces équipes portent les applications `critical`
  (règle de sévérité).

## 4. Indicateurs par équipe et budget (q04)

| Équipe | Incidents | Coût run / 1 000 appels prod | Incidents / 100 k€ de run |
|---|---|---|---|
| Support | 50 | 394 € | 112,7 |
| Mobile | 44 | 657 € | 59,5 |
| Identity | 49 | 790 € | 55,2 |
| Data Platform | 60 | 1 340 € | 39,9 |
| Risk | 50 | 1 132 € | 39,0 |
| Payments | 38 | 926 € | 36,7 |

Le budget run annuel est ramené à la période (× 90 / 365). Les volumes et les
taux d'erreur sont quasi identiques entre équipes. Les écarts de ce tableau
viennent donc **des budgets, pas du comportement des applications** : Support a
le plus petit budget run (180 k€), d'où le ratio le plus élevé.

## 5. Interprétation technique

- Le pipeline fonctionne de bout en bout, et ses contrôles ont mis en évidence
  des **défauts de génération du jeu de données** (journées recopiées,
  déploiements anachroniques, codes d'erreur manquants) qu'une simple analyse
  des indicateurs n'aurait pas révélés.
- Les indicateurs métier sont presque uniformes, ce qui est typique de données
  synthétiques. Avec des données réelles, la même chaîne ferait ressortir les
  applications et les équipes à problème.
- Les seuils d'incident sont calibrés au 99ᵉ percentile de la distribution
  observée. Sur des données aléatoires, la plupart des « incidents » sont donc
  des fluctuations statistiques, pas des pannes réelles.
