"""
etl/config.py
Configuration centralisée du pipeline ETL DVF.

POURQUOI CE FICHIER EXISTE
---------------------------
Avant cette refonte, chaque script (01_extract.py, 02_clean.py, ...)
calculait ses propres chemins, parfois en RELATIF ("data/raw", ce qui ne
marche que si on lance Python depuis la racine du projet), parfois en
ABSOLU via __file__ (ce qui marche toujours, mais de façon incohérente
d'un script à l'autre — 01 et 02 utilisaient le mode relatif, 03/04/05
le mode absolu).

Cette incohérence est sans danger tant qu'on exécute les scripts à la
main depuis le dossier du projet. Elle devient un bug réel dès que :
  - Airflow exécute le code avec un répertoire de travail différent,
  - le code tourne dans un conteneur Docker où l'on veut que les
    données vivent sur un volume monté (donc un chemin différent),
  - on veut surcharger un chemin en production sans toucher au code
    (ex: pointer vers un disque plus gros).

Ce module lit des variables d'environnement (avec des valeurs par défaut
qui reproduisent EXACTEMENT le comportement actuel en local) et expose
des chemins absolus. C'est désormais le SEUL endroit du projet où l'on
construit des chemins — tous les scripts l'importent au lieu de
recalculer leurs propres Path().

VARIABLES D'ENVIRONNEMENT RECONNUES (toutes optionnelles)
-----------------------------------------------------------
ETL_HOME         racine du projet (par défaut : dossier parent de etl/)
ETL_DATA_DIR     dossier des données (par défaut : ETL_HOME/data)
ETL_OUTPUT_DIR   dossier des sorties CSV/rapports (par défaut : ETL_HOME/output)
ETL_DB_PATH      chemin du fichier SQLite (par défaut : ETL_DATA_DIR/dw_dvf.db)
DVF_YEARS        années à extraire, séparées par des virgules (ex: "2022,2023")
DVF_DEPTS        départements à extraire, séparés par des virgules (ex: "75,69")
DVF_MODE         "full" ou "incremental"
"""

import os
from pathlib import Path

# Racine du projet. En local, c'est le dossier qui contient etl/.
# En conteneur Docker, on la fixera explicitement à /opt/airflow (voir
# Dockerfile et docker-compose.yml) via la variable ETL_HOME.
ETL_HOME = Path(os.environ.get("ETL_HOME", Path(__file__).resolve().parent.parent))

DATA_DIR = Path(os.environ.get("ETL_DATA_DIR", ETL_HOME / "data"))
RAW_DIR = DATA_DIR / "raw"
LOG_DIR = Path(os.environ.get("ETL_LOG_DIR", DATA_DIR / "logs"))

OUTPUT_DIR = Path(os.environ.get("ETL_OUTPUT_DIR", ETL_HOME / "output"))
REPORTS_DIR = OUTPUT_DIR / "reports"

DB_PATH = Path(os.environ.get("ETL_DB_PATH", DATA_DIR / "dw_dvf.db"))

# Paramètres métier par défaut, surchargeables sans toucher au code.
# Utilisés par le DAG Airflow et par "docker compose run etl".
DEFAULT_YEARS = [int(y) for y in os.environ.get("DVF_YEARS", "2022,2023").split(",")]
DEFAULT_DEPTS = [d.strip() for d in os.environ.get("DVF_DEPTS", "75").split(",")]
DEFAULT_MODE = os.environ.get("DVF_MODE", "full")

# On crée les dossiers nécessaires dès l'import de ce module : ainsi,
# n'importe quel script qui fait `from etl import config` est garanti
# de trouver des dossiers existants, sans dupliquer des .mkdir() partout.
for _d in (DATA_DIR, RAW_DIR, LOG_DIR, OUTPUT_DIR, REPORTS_DIR):
    _d.mkdir(parents=True, exist_ok=True)
