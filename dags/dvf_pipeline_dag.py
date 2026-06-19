"""
dags/dvf_pipeline_dag.py
DAG Airflow qui orchestre le pipeline ETL DVF : extract -> clean -> enrich -> load.

Ce DAG ne contient AUCUNE logique métier : il se contente d'appeler les
fonctions de etl/airflow_tasks.py, qui elles-mêmes appellent les scripts
existants 01_extract.py à 04_load.py sans les modifier en profondeur
(seuls les chemins ont été centralisés dans etl/config.py).

Écrit avec la TaskFlow API d'Airflow 3.x (décorateurs @dag / @task issus
de airflow.sdk). C'est l'API recommandée depuis Airflow 2.0+ : on écrit
des fonctions Python normales, Airflow se charge de créer les tâches et
de calculer les dépendances entre elles.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pendulum

# Rend le package etl/ importable depuis le DAG (qui vit dans dags/, pas
# dans etl/). Même principe de bootstrap que dans les scripts 01 à 05.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from airflow.sdk import dag, task  # noqa: E402

from etl import airflow_tasks, config  # noqa: E402


# ---------------------------------------------------------------------------
# Callback de monitoring : appelé automatiquement par Airflow si une tâche
# échoue (objectif "monitoring, logs et gestion des erreurs"). Ici on se
# contente d'écrire dans les logs Airflow ; pour aller plus loin, on peut
# brancher un webhook Slack/Teams ou un EmailOperator ici (voir le README,
# section "Aller plus loin").
# ---------------------------------------------------------------------------
def alert_on_failure(context):
    task_id = context["task_instance"].task_id
    dag_id = context["dag"].dag_id
    run_id = context["run_id"]
    exception = context.get("exception")
    print(
        f"🚨 [ALERTE PIPELINE] La tâche « {task_id} » du DAG « {dag_id} » "
        f"a échoué (run_id={run_id}). Erreur : {exception}"
    )
    # Exemple pour brancher une alerte Slack plus tard :
    # from airflow.providers.slack.notifications.slack import send_slack_notification
    # send_slack_notification(slack_conn_id="slack_default", text=f"Échec : {task_id}")()


default_args = {
    "owner": "data-engineering",
    "retries": 2,                                    # nb de tentatives Airflow par tâche
    "retry_delay": pendulum.duration(minutes=2),      # délai entre 2 tentatives
    "on_failure_callback": alert_on_failure,
}


@dag(
    dag_id="dvf_pipeline",
    description="Pipeline ETL DVF — extraction, nettoyage, enrichissement, chargement DW",
    schedule="0 6 * * *",            # tous les jours à 6h00 — None pour désactiver le planning
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,                   # ne pas rejouer tout l'historique au premier déploiement
    max_active_runs=1,               # une seule exécution du pipeline à la fois
    default_args=default_args,
    tags=["etl", "dvf", "data-warehouse"],
)
def dvf_pipeline():
    """
    ### Pipeline ETL DVF

    Reproduit fidèlement 05_pipeline.py mais avec un suivi par phase dans
    l'UI Airflow. Années/départements/mode sont configurés via les
    variables d'environnement DVF_YEARS / DVF_DEPTS / DVF_MODE (voir
    etl/config.py et le fichier .env du docker-compose).
    """

    @task(task_id="extract")
    def extract_task():
        return airflow_tasks.extract()

    @task(task_id="clean")
    def clean_task():
        return airflow_tasks.clean()

    @task(task_id="enrich")
    def enrich_task():
        return airflow_tasks.enrich()

    @task(task_id="load")
    def load_task():
        return airflow_tasks.load()

    # Dépendances explicites : enrich ne démarre que si clean a réussi, etc.
    extract_task() >> clean_task() >> enrich_task() >> load_task()


dvf_pipeline()
