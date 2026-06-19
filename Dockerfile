# =============================================================================
# Dockerfile
# =============================================================================
# Cette image sert à TOUT le projet :
#   - aux services Airflow (api-server, scheduler, dag-processor, triggerer,
#     init) définis dans docker-compose.yml,
#   - au service "etl", qui permet de lancer le pipeline en ligne de
#     commande SANS passer par Airflow (objectif 5 : "docker compose run").
#
# On part de l'image officielle Apache Airflow (qui contient déjà Python,
# Airflow, et tous les outils nécessaires à son fonctionnement), et on
# ajoute juste les 3 dépendances Python de notre pipeline ETL
# (pandas, requests, tenacity).
#
# Le code (etl/, dags/) N'EST PAS copié dans l'image : il est monté en
# volume par docker-compose.yml. Avantage pour un débutant : modifier un
# fichier .py et relancer le conteneur suffit, pas besoin de reconstruire
# l'image à chaque changement de code. On ne reconstruit (`docker compose
# build`) que si on touche à requirements.txt.
# =============================================================================

FROM apache/airflow:3.2.2-python3.12

# Copie uniquement requirements.txt à cette étape : Docker met en cache
# cette couche tant que ce fichier ne change pas. Résultat : les futures
# reconstructions (après une modif de code) réutilisent le cache et sont
# quasi instantanées, au lieu de retélécharger pandas à chaque fois.
COPY requirements.txt /requirements.txt

# L'image officielle Airflow refuse les installations pip en tant que
# root (bonne pratique de sécurité) : on doit explicitement repasser sur
# l'utilisateur "airflow" avant d'installer quoi que ce soit.
USER airflow

RUN pip install --no-cache-dir -r /requirements.txt
