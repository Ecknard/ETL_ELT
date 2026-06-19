"""
etl/airflow_tasks.py
Fonctions appelées par le DAG Airflow (dags/dvf_pipeline_dag.py).

PHILOSOPHIE DE CE FICHIER
---------------------------
On NE réécrit PAS la logique métier. Chaque fonction ci-dessous :
  1. charge dynamiquement le script numéroté correspondant (01 à 04),
     exactement comme le fait déjà 05_pipeline.py (même fonction
     _import_phase, copiée ici pour ne pas créer de dépendance croisée
     fragile entre 05_pipeline.py et ce fichier) ;
  2. appelle sa fonction run_xxx() ;
  3. journalise le résultat dans la table etl_audit_log de la base
     SQLite (même table que celle utilisée par 05_pipeline.py — donc
     qu'on lance le pipeline en CLI ou via Airflow, l'audit log est
     unifié au même endroit).

POURQUOI 4 FONCTIONS SÉPARÉES ET PAS UN SEUL run_pipeline() ?
-----------------------------------------------------------------
Avec une tâche Airflow par phase :
  - la Graph View d'Airflow montre le vrai déroulé du pipeline
    (extract -> clean -> enrich -> load), avec la durée et le statut
    de CHAQUE étape ;
  - si la phase "enrich" échoue (ex: API INSEE indisponible), on peut
    cliquer sur cette seule tâche dans l'UI et faire "Clear" pour la
    relancer, SANS retélécharger les données DVF (déjà en cache) ni
    refaire le nettoyage ;
  - chaque tâche profite des retries et alertes Airflow indépendamment.

COMMENT LES DONNÉES CIRCULENT ENTRE LES TÂCHES
--------------------------------------------------
PAS par XCom (le backend XCom est la base de métadonnées Airflow — il ne
faut jamais y faire transiter de gros DataFrames). Les fonctions run_xxx()
des scripts 01-04 savent déjà relire le fichier produit par la phase
précédente quand on ne leur passe pas de DataFrame en argument (ex:
phase2.run_cleaning() sans argument relit output/dvf_raw_combined.csv).
On réutilise donc directement ce mécanisme existant : chaque tâche écrit
son résultat sur le volume Docker partagé (./output, ./data), et la
tâche suivante le relit depuis là.
"""

import importlib.util
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from etl import config

logger = logging.getLogger(__name__)


def _import_phase(filename: str, alias: str):
    """Charge etl/0X_xxx.py comme un module Python.
    Nécessaire car un nom de fichier commençant par un chiffre n'est pas
    un identifiant Python valide (`import 01_extract` est une erreur de
    syntaxe) : on passe donc par importlib, qui n'a pas cette contrainte."""
    path = config.ETL_HOME / "etl" / filename
    spec = importlib.util.spec_from_file_location(alias, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _log_audit(phase: str, debut: datetime, fin: datetime, statut: str,
                nb_sortie, message: str | None) -> None:
    """Trace l'exécution dans etl_audit_log (même table/schéma que 05_pipeline.py)."""
    config.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(config.DB_PATH)
    try:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS etl_audit_log (
                   id INTEGER PRIMARY KEY AUTOINCREMENT, phase TEXT, debut TEXT,
                   fin TEXT, statut TEXT, nb_entree INTEGER, nb_sortie INTEGER,
                   message TEXT)"""
        )
        conn.execute(
            """INSERT INTO etl_audit_log
               (phase, debut, fin, statut, nb_entree, nb_sortie, message)
               VALUES (?, ?, ?, ?, NULL, ?, ?)""",
            (phase, debut.isoformat(), fin.isoformat(), statut, nb_sortie, message),
        )
        conn.commit()
    finally:
        conn.close()


def _run_phase(phase_name: str, func, *args, **kwargs):
    debut = datetime.now(timezone.utc)
    try:
        result = func(*args, **kwargs)
        fin = datetime.now(timezone.utc)
        nb_sortie = len(result) if hasattr(result, "__len__") else result
        _log_audit(phase_name, debut, fin, "success", nb_sortie, None)
        logger.info(f"[airflow_tasks] Phase « {phase_name} » OK -> {nb_sortie}")
        return nb_sortie
    except Exception as exc:
        fin = datetime.now(timezone.utc)
        _log_audit(phase_name, debut, fin, "error", None, str(exc))
        logger.error(f"[airflow_tasks] Phase « {phase_name} » ÉCHEC : {exc}")
        raise  # IMPORTANT : Airflow doit voir l'exception pour marquer la tâche en rouge


# ---------------------------------------------------------------------------
# Une fonction par phase, appelée par dags/dvf_pipeline_dag.py
# ---------------------------------------------------------------------------
def extract(**context) -> int:
    phase1 = _import_phase("01_extract.py", "phase1_extract")
    return _run_phase("extract", phase1.run_extraction, config.DEFAULT_YEARS, config.DEFAULT_DEPTS)


def clean(**context) -> int:
    phase2 = _import_phase("02_clean.py", "phase2_clean")
    return _run_phase("clean", phase2.run_cleaning)


def enrich(**context) -> int:
    phase3 = _import_phase("03_enrich.py", "phase3_enrich")
    return _run_phase("enrich", phase3.run_enrich)


def load(**context) -> int:
    phase4 = _import_phase("04_load.py", "phase4_load")
    return _run_phase("load", phase4.run_load, None, config.DB_PATH, config.DEFAULT_MODE)
