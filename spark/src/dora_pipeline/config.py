"""Chemins du Data Lake et paramètres du pipeline.

Un seul endroit décrit l'organisation HDFS. Le même code tourne sur Docker
(/user/hadoop/datalake) et sur le cluster (/user/<compte>/datalake) : seul
--base-path change.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Paths:
    base: str

    # Zone raw : données brutes fournies, jamais modifiées par le pipeline.
    @property
    def raw_logs(self):
        return f"{self.base}/raw/application_logs"

    # Zone reference : référentiels fournis.
    def reference(self, name):
        return f"{self.base}/reference/{name}"

    # Zone processed : résultats Spark.
    @property
    def events(self):
        return f"{self.base}/processed/events"

    @property
    def daily_app_metrics(self):
        return f"{self.base}/processed/daily_app_metrics"

    @property
    def daily_team_metrics(self):
        return f"{self.base}/processed/daily_team_metrics"

    @property
    def team_budget_kpis(self):
        return f"{self.base}/processed/team_budget_kpis"

    @property
    def deployment_metrics(self):
        return f"{self.base}/processed/deployment_metrics"

    @property
    def incidents(self):
        return f"{self.base}/processed/incidents"

    # Zone audit : rejets, contrôles et traces d'exécution.
    @property
    def rejects(self):
        return f"{self.base}/audit/rejects"

    @property
    def quality_checks(self):
        return f"{self.base}/audit/quality_checks"

    @property
    def replayed_days(self):
        return f"{self.base}/audit/replayed_days"

    @property
    def run_summary(self):
        return f"{self.base}/audit/run_summary"

    def run_report(self, run_id):
        return f"{self.base}/audit/runs/run_id={run_id}/run_summary.json"


@dataclass(frozen=True)
class IncidentRules:
    """Seuils de détection d'incidents (fenêtres d'une heure, prod).

    Calibrés sur la distribution observée (jeu Docker, 25 920 fenêtres
    app x heure) : en prod une fenêtre compte ~26 appels, avec un taux 5xx
    médian de 7 % (99e percentile : 23 %) et un taux hors SLA médian de 30 %
    (99e percentile : 52 %). Les seuils ci-dessous ne retiennent donc que
    ~1 % des fenêtres, soit environ 3 incidents par jour.
    """

    # En dessous de ce volume, un taux d'erreur n'est pas significatif.
    min_events_per_hour: int = 15
    # Taux d'erreurs serveur (5xx) déclenchant un incident.
    server_error_rate_threshold: float = 0.25
    # Part d'appels hors SLA déclenchant un incident.
    sla_breach_rate_threshold: float = 0.55
    # Au-delà, l'incident est classé CRITICAL.
    critical_server_error_rate: float = 0.35
