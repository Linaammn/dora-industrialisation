# Jeu de test « sale »

`mini_datalake/` reprend les référentiels fournis et un seul jour de logs
(`year=2026/month=03/day=01`) volontairement corrompu, pour vérifier chaque
règle de rejet. Les vraies données ne contiennent aucune ligne invalide.

| Ligne | Cas | Résultat attendu |
|---|---|---|
| 1 | `evt-0001` | valide |
| 2 | `evt-0001` | doublon de evt-0001 -> DUPLICATE_EVENT_ID |
| 3 | `evt-0003` | app_id vide -> MISSING_MANDATORY_FIELD |
| 4 | `evt-0004` | horodatage invalide -> INVALID_TIMESTAMP |
| 5 | `evt-0005` | status_code non numérique -> INVALID_TYPE |
| 6 | `evt-0006` | durée négative -> OUT_OF_RANGE |
| 7 | `evt-0007` | environnement inconnu -> INVALID_ENVIRONMENT |
| 8 | `evt-0008` | date hors partition -> DATE_PARTITION_MISMATCH |
| 9 | `evt-0009` | application inconnue -> UNKNOWN_APP_ID |
| 10 | `evt-0010` | valide avec avertissements (severity, flag SLA, deploiement inconnu, 5xx sans error_code) |
| 11 | `evt-0011` | valide, erreur serveur normale |
| 12 | `evt-0012` | ligne tronquée -> MALFORMED_LINE |
