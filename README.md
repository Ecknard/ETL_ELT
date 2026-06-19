# Pipeline ETL DVF — Version Dockerisée + Airflow

Ce projet est la migration de votre pipeline ETL Python (5 scripts) vers une
architecture professionnelle conteneurisée, orchestrée par Apache Airflow
3.2.2. **Votre logique métier n'a pas changé** : seules les questions de
chemins, de configuration et d'orchestration ont été industrialisées.

---

## 1. Vue d'ensemble — qu'est-ce qui a changé ?

| Avant | Après |
|---|---|
| Chemins relatifs/absolus mélangés (`Path("data/raw")` vs `Path(__file__).parent/"data"`) | Un seul fichier `etl/config.py`, basé sur des variables d'environnement |
| Lancement manuel : `python 05_pipeline.py --year 2022 --dept 75` | 3 façons de lancer : manuellement, via `docker compose run etl`, ou via l'UI Airflow |
| Aucune planification automatique | DAG Airflow planifié tous les jours à 6h (modifiable) |
| Logs dans un seul fichier `data/logs/pipeline.log` | Logs Airflow par tâche (UI) + fichier `pipeline.log` toujours présent |
| Échec = tout le pipeline s'arrête, on relance tout depuis le début | Échec d'une phase = on relance UNIQUEMENT cette phase depuis l'UI Airflow |
| SQLite uniquement | SQLite toujours utilisé pour le Data Warehouse métier, mais chemin paramétrable (`ETL_DB_PATH`) pour préparer la bascule vers PostgreSQL |

**Important : votre code des phases 1 à 4 (`01_extract.py` à `04_load.py`)
n'a quasiment pas changé.** Seul l'en-tête de chaque fichier a été modifié
pour utiliser `etl/config.py` au lieu de calculer ses propres chemins.
Toutes les fonctions (`download_dvf`, `deduplicate`, `join_geographie`,
`load_fact_mutation`, etc.) sont identiques à 100%.

---

## 2. Arborescence complète du projet

```
projet_etl_dvf/
├── Dockerfile                      # Image Airflow + dépendances ETL (pandas, requests, tenacity)
├── docker-compose.yml              # Stack complète : Postgres + Airflow + service "etl"
├── requirements.txt                # Dépendances Python du pipeline ETL
├── .env.example                    # Modèle de variables d'environnement (à copier en .env)
├── .gitignore
├── .dockerignore
├── README.md                       # Ce fichier
│
├── dags/
│   └── dvf_pipeline_dag.py         # Le DAG Airflow (extract -> clean -> enrich -> load)
│
├── etl/                             # Votre code, légèrement adapté
│   ├── __init__.py
│   ├── config.py                   # NOUVEAU : configuration centralisée des chemins
│   ├── 01_extract.py               # Modifié : imports + chemins uniquement
│   ├── 02_clean.py                 # Modifié : imports + chemins uniquement
│   ├── 03_enrich.py                # Modifié : imports + chemins uniquement
│   ├── 04_load.py                  # Modifié : imports + chemins uniquement
│   ├── 05_pipeline.py              # Modifié : imports + chemins uniquement
│   └── airflow_tasks.py            # NOUVEAU : pont entre Airflow et vos scripts
│
├── data/                            # Volume Docker : données + base SQLite
│   ├── raw/                         # Fichiers DVF bruts téléchargés (cache)
│   ├── logs/                        # pipeline.log (logs de vos scripts)
│   └── dw_dvf.db                    # Le Data Warehouse SQLite (généré au 1er run)
│
├── output/                          # Volume Docker : CSV intermédiaires + rapports
│   └── reports/
│
├── logs/                            # Volume Docker : logs INTERNES d'Airflow (différents de data/logs)
├── plugins/                         # Volume Docker : plugins Airflow (vide pour l'instant)
└── config/                          # Volume Docker : config Airflow custom (vide pour l'instant)
```

### Pourquoi un dossier `etl/` séparé de `dags/` ?

C'est une convention Airflow standard : le dossier `dags/` ne doit contenir
QUE la définition des DAGs (le "quoi planifier"), pas la logique métier
(le "comment faire le travail"). Cela permet de tester `etl/01_extract.py`
tout seul, sans avoir besoin qu'Airflow tourne.

---

## 3. Le fichier clé à comprendre en premier : `etl/config.py`

```python
import os
from pathlib import Path

ETL_HOME = Path(os.environ.get("ETL_HOME", Path(__file__).resolve().parent.parent))
DATA_DIR = Path(os.environ.get("ETL_DATA_DIR", ETL_HOME / "data"))
RAW_DIR = DATA_DIR / "raw"
LOG_DIR = Path(os.environ.get("ETL_LOG_DIR", DATA_DIR / "logs"))
OUTPUT_DIR = Path(os.environ.get("ETL_OUTPUT_DIR", ETL_HOME / "output"))
DB_PATH = Path(os.environ.get("ETL_DB_PATH", DATA_DIR / "dw_dvf.db"))

DEFAULT_YEARS = [int(y) for y in os.environ.get("DVF_YEARS", "2022,2023").split(",")]
DEFAULT_DEPTS = [d.strip() for d in os.environ.get("DVF_DEPTS", "75").split(",")]
DEFAULT_MODE = os.environ.get("DVF_MODE", "full")
```

**Pédagogie : pourquoi des variables d'environnement et pas juste des
constantes en dur ?**

C'est le principe du *"12-factor app"* (un standard très répandu en
Data/DevOps) : la configuration qui change selon l'environnement
(local / Docker / production) ne doit JAMAIS être écrite en dur dans le
code, mais lue depuis l'environnement d'exécution. Avantages concrets ici :

- en local, sans rien configurer, tout fonctionne comme avant (valeurs par
  défaut identiques à votre projet original) ;
- dans Docker, `docker-compose.yml` fixe `ETL_DATA_DIR=/opt/airflow/data`
  sans qu'on touche à une seule ligne de Python ;
- demain, pour passer en PostgreSQL, on pourra ajouter une variable
  `ETL_DB_URL` sans casser le comportement SQLite actuel.

---

## 4. Le `Dockerfile` complet (déjà créé dans le projet)

```dockerfile
FROM apache/airflow:3.2.2-python3.12

COPY requirements.txt /requirements.txt

USER airflow

RUN pip install --no-cache-dir -r /requirements.txt
```

**Pédagogie ligne par ligne :**

- `FROM apache/airflow:3.2.2-python3.12` : on ne part pas de zéro. On part
  d'une image officielle qui contient déjà Python, Airflow et toutes ses
  dépendances internes. Cela évite de réinventer une installation Airflow
  complète à la main (des centaines de paquets).
- `COPY requirements.txt /requirements.txt` puis `RUN pip install` : on
  installe SEULEMENT vos 3 dépendances (`pandas`, `requests`, `tenacity`).
  En copiant uniquement ce fichier avant l'installation (et pas tout le
  code), Docker peut **mettre cette étape en cache** : si vous modifiez un
  script Python sans toucher à `requirements.txt`, la reconstruction de
  l'image sera quasi instantanée (pas de retéléchargement de pandas).
- `USER airflow` : l'image officielle interdit d'installer des paquets
  Python en tant que `root` par sécurité (bonne pratique : un conteneur
  compromis avec un utilisateur non-root limite les dégâts possibles).

**Pourquoi ne pas copier `etl/` et `dags/` dans l'image avec `COPY` ?**
Parce qu'on les monte en **volume** dans `docker-compose.yml` à la place.
Résultat pour vous, débutant Docker : vous modifiez un fichier `.py` sur
votre machine, vous n'avez RIEN à reconstruire, le conteneur voit le
changement immédiatement (juste besoin de relancer la tâche/le service).

---

## 5. Le `docker-compose.yml` complet (déjà créé dans le projet)

Le fichier est dans le projet (`docker-compose.yml`). Voici les concepts
clés à comprendre :

### 5.1 — `x-airflow-common` : éviter la répétition

```yaml
x-airflow-common: &airflow-common
  build: .
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    ...
  volumes:
    - ./dags:/opt/airflow/dags
    - ./etl:/opt/airflow/etl
    ...
```

Airflow a besoin de PLUSIEURS conteneurs (api-server, scheduler,
dag-processor, triggerer) qui partagent presque toute la même
configuration. Plutôt que de la copier-coller 4 fois, on la définit une
seule fois sous `x-airflow-common` (une "ancre" YAML, repérable au `&`), et
chaque service la réutilise avec `<<: *airflow-common` (le "alias").

### 5.2 — Pourquoi `LocalExecutor` et pas `CeleryExecutor` ?

La documentation officielle d'Airflow propose par défaut `CeleryExecutor`,
qui nécessite Redis + des conteneurs "worker" supplémentaires — pensé pour
distribuer l'exécution sur PLUSIEURS machines. Pour un projet local/
pédagogique sur une seule machine, c'est inutilement complexe.
**`LocalExecutor` exécute les tâches directement dans le conteneur du
scheduler** : plus simple à comprendre, moins de conteneurs à superviser,
largement suffisant tant que vous ne distribuez pas l'exécution.

### 5.3 — Les services Airflow (architecture Airflow 3.x)

| Service | Rôle |
|---|---|
| `postgres` | Base de métadonnées d'**Airflow** (DAGs, runs, utilisateurs). **Ce n'est PAS votre Data Warehouse** — `dw_dvf.db` reste en SQLite. |
| `airflow-init` | Tâche ponctuelle : prépare la base Airflow, crée l'utilisateur admin, puis s'arrête (normal de la voir "Exited (0)"). |
| `airflow-apiserver` | Sert l'interface web sur `http://localhost:8080` et l'API REST. |
| `airflow-scheduler` | Surveille les DAGs et déclenche les tâches dont les dépendances sont satisfaites. |
| `airflow-dag-processor` | Lit et valide les fichiers du dossier `dags/` (processus séparé du scheduler depuis Airflow 3, pour la sécurité). |
| `airflow-triggerer` | Gère les tâches en attente asynchrone (pas utilisé par votre pipeline actuel, mais fait partie du socle standard). |
| `etl` | **Service additionnel, propre à ce projet** : exécute `05_pipeline.py` directement, sans passer par Airflow. |

### 5.4 — Le service `etl` (objectif "lancer tout le pipeline avec docker compose")

```yaml
etl:
  build: .
  profiles: ["tools"]
  entrypoint: ["python"]
  command: ["etl/05_pipeline.py"]
```

`profiles: ["tools"]` signifie que ce service **ne démarre jamais** avec un
simple `docker compose up` (qui ne lance que la stack Airflow). Il ne se
lance que si vous l'appelez explicitement :

```bash
docker compose run --rm etl python etl/05_pipeline.py --mode full --year 2022 2023 --dept 75
```

C'est volontaire : on sépare clairement "faire tourner Airflow en continu"
(`docker compose up`) de "lancer le pipeline une fois, pour tester"
(`docker compose run etl ...`).

---

## 6. Le DAG Airflow complet (déjà créé dans `dags/dvf_pipeline_dag.py`)

```python
from airflow.sdk import dag, task
import pendulum
from etl import airflow_tasks

@dag(
    dag_id="dvf_pipeline",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "dvf", "data-warehouse"],
)
def dvf_pipeline():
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

    extract_task() >> clean_task() >> enrich_task() >> load_task()

dvf_pipeline()
```

**Pédagogie :**

- `@dag(...)` et `@task` viennent de la **TaskFlow API**, la façon moderne
  d'écrire des DAGs Airflow (depuis Airflow 2.0). Vous écrivez des
  fonctions Python normales ; Airflow se charge de créer les tâches et
  d'enregistrer leurs dépendances.
- `schedule="0 6 * * *"` : syntaxe **cron** classique → tous les jours à
  6h00. Mettez `schedule=None` si vous voulez déclencher le pipeline
  uniquement à la main depuis l'UI.
- `catchup=False` : **très important pour un débutant**. Sans cette ligne,
  au premier déploiement, Airflow essaierait de rejouer TOUTES les
  exécutions passées depuis `start_date` jusqu'à aujourd'hui (ici, des
  mois de runs DVF d'un coup !). `catchup=False` dit "ne joue que les runs
  à partir de maintenant".
- `max_active_runs=1` : empêche deux exécutions du pipeline de tourner en
  même temps (utile si une exécution dure plus longtemps que l'intervalle
  de planification).
- `extract_task() >> clean_task() >> enrich_task() >> load_task()` :
  l'opérateur `>>` signifie "doit s'exécuter après". C'est ce qui dessine
  le graphe que vous verrez dans l'UI Airflow (Graph View).

### Pourquoi 4 tâches séparées, et pas un seul gros `@task` qui appelle `05_pipeline.py` ?

C'est un choix de conception volontaire, expliqué en détail dans
`etl/airflow_tasks.py`. En résumé :

- **Visibilité** : vous voyez dans l'UI Airflow la durée et le statut de
  CHAQUE phase séparément, pas juste "le pipeline a tourné 40 secondes".
- **Reprise ciblée** : si la phase `enrich` échoue (ex: l'API INSEE est
  indisponible), vous cliquez sur cette tâche dans l'UI et faites "Clear"
  pour la relancer SEULE — sans retélécharger les fichiers DVF (déjà en
  cache local) ni refaire le nettoyage.
- **Comment les données circulent entre les tâches ?** PAS par XCom (le
  mécanisme de passage de données natif d'Airflow) : XCom est stocké dans
  la base de métadonnées et n'est pas fait pour de gros volumes. Vos
  fonctions `run_xxx()` savent déjà relire le fichier produit par la phase
  précédente (ex: `run_cleaning()` sans argument relit
  `output/dvf_raw_combined.csv`) — on réutilise directement ce mécanisme
  existant, via le volume Docker partagé `./output`.

---

## 7. Modifications apportées à vos scripts Python (résumé)

Pour chacun des fichiers `01_extract.py` à `05_pipeline.py`, **seul l'en-tête
a changé** :

```python
# AVANT (exemple dans 01_extract.py)
os.makedirs("data/logs", exist_ok=True)
logging.basicConfig(..., handlers=[..., logging.FileHandler("data/logs/pipeline.log")])
DATA_RAW = Path("data/raw")
OUTPUT_DIR = Path("output")
```

```python
# APRÈS
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from etl import config

logging.basicConfig(..., handlers=[..., logging.FileHandler(config.LOG_DIR / "pipeline.log")])
DATA_RAW = config.RAW_DIR
OUTPUT_DIR = config.OUTPUT_DIR
```

**Toutes les fonctions métier sont identiques au caractère près** :
`download_dvf`, `deduplicate`, `convert_types`, `join_geographie`,
`calcul_prix_m2`, `load_fact_mutation`, `run_pipeline`, etc. n'ont pas
été touchées.

### Le bloc `sys.path.insert(...)` — pourquoi est-il nécessaire ?

Vos fichiers s'appellent `01_extract.py`, `02_clean.py`... Un nom de
fichier qui commence par un chiffre **n'est pas un identifiant Python
valide** : `import 01_extract` est une erreur de syntaxe, et
`from etl import 01_extract` aussi. Votre propre `05_pipeline.py`
contournait déjà ce problème avec `importlib` pour charger les 4 scripts.
Ce même problème nous empêche d'utiliser un `from etl import config` "tout
simple" car Python a besoin que le dossier PARENT de `etl/` soit sur son
chemin de recherche de modules (`sys.path`). La ligne :

```python
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
```

ajoute ce dossier parent à `sys.path`, **quel que soit le contexte
d'exécution** (script lancé à la main, chargé par `importlib` depuis
`05_pipeline.py`, ou exécuté par Airflow) — donc `from etl import config`
fonctionne toujours, de façon fiable.

### Nouveau fichier : `etl/airflow_tasks.py`

C'est le SEUL fichier vraiment nouveau côté logique (en dehors de
`config.py`). Il ne contient aucune règle métier : il appelle vos
fonctions `run_extraction`, `run_cleaning`, `run_enrich`, `run_load`
existantes, et journalise le résultat dans la table `etl_audit_log` (la
même table que celle déjà créée par `04_load.py`).

---

## 8. Variables d'environnement nécessaires

Toutes sont documentées dans `.env.example`. Résumé :

| Variable | Rôle | Défaut |
|---|---|---|
| `AIRFLOW_UID` | UID Linux pour éviter des fichiers appartenant à `root` | `50000` |
| `_AIRFLOW_WWW_USER_USERNAME` / `_PASSWORD` | Identifiants de connexion à l'UI Airflow | `airflow` / `airflow` |
| `AIRFLOW__API_AUTH__JWT_SECRET` | Secret interne d'authentification entre composants Airflow | à changer en prod |
| `DVF_YEARS` | Années DVF à traiter, séparées par des virgules | `2022,2023` |
| `DVF_DEPTS` | Départements à traiter | `75` |
| `DVF_MODE` | `full` ou `incremental` | `full` |
| `ETL_HOME`, `ETL_DATA_DIR`, `ETL_OUTPUT_DIR`, `ETL_DB_PATH` | Chemins internes (déjà fixés dans `docker-compose.yml`, à ne modifier que pour des cas avancés) | voir `docker-compose.yml` |

---

## 9. Volumes Docker nécessaires

| Volume hôte | Chemin conteneur | Contenu |
|---|---|---|
| `./dags` | `/opt/airflow/dags` | Le DAG Airflow |
| `./etl` | `/opt/airflow/etl` | Votre code Python (01 à 05 + config + airflow_tasks) |
| `./data` | `/opt/airflow/data` | Données brutes, logs métier, **base SQLite `dw_dvf.db`** |
| `./output` | `/opt/airflow/output` | CSV intermédiaires + rapports de supervision |
| `./logs` | `/opt/airflow/logs` | Logs INTERNES d'Airflow (différents de `data/logs/pipeline.log`) |
| `./plugins` | `/opt/airflow/plugins` | Plugins Airflow custom (vide pour l'instant) |
| `./config` | `/opt/airflow/config` | Configuration Airflow custom (vide pour l'instant) |
| `postgres-db-volume` (volume Docker nommé, pas un dossier local) | `/var/lib/postgresql/data` | Métadonnées Airflow (DAGs, runs...) |

**Point clé à bien comprendre** : grâce aux volumes `./data` et
`./output`, **vos données et votre base SQLite survivent** à un
`docker compose down` (qui arrête et supprime les conteneurs). Seul un
`docker compose down -v` supprimerait aussi le volume nommé
`postgres-db-volume` (métadonnées Airflow) — mais jamais vos données DVF,
qui sont sur des dossiers de votre machine, pas dans un volume Docker
"caché".

---

## 10. Installation étape par étape

### Prérequis
- Docker Desktop installé (Windows/Mac) ou Docker Engine + Docker Compose
  (Linux), version récente (Docker Compose v2.14+).
- Au moins 4 Go de RAM allouée à Docker, 2 CPU, 10 Go d'espace disque libre.

### Étape 1 — Récupérer le projet et se placer dedans

```bash
cd projet_etl_dvf
```

### Étape 2 — Créer le fichier `.env`

```bash
cp .env.example .env
```

Sous Linux uniquement, ajustez `AIRFLOW_UID` à votre utilisateur réel :

```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
```

### Étape 3 — Construire l'image Docker

```bash
docker compose build
```

*(Première fois : peut prendre quelques minutes, le temps de télécharger
l'image officielle Airflow et d'installer pandas/requests/tenacity.)*

### Étape 4 — Initialiser Airflow (une seule fois)

```bash
docker compose up airflow-init
```

Vous devez voir, vers la fin des logs, un message confirmant la création
de l'utilisateur admin et la version d'Airflow installée. Le conteneur
s'arrête ensuite tout seul (`Exited (0)`) — **c'est normal**.

### Étape 5 — Démarrer toute la stack Airflow

```bash
docker compose up -d
```

Le `-d` lance les conteneurs en arrière-plan ("detached"). Patientez 30 à
60 secondes que tous les services passent en "healthy" :

```bash
docker compose ps
```

### Étape 6 — Ouvrir l'interface Airflow

Ouvrez `http://localhost:8080` dans votre navigateur.
Identifiants par défaut : `airflow` / `airflow` (modifiables dans `.env`).

### Étape 7 — Lancer le pipeline depuis l'UI Airflow

1. Dans la liste des DAGs, trouvez `dvf_pipeline`.
2. Cliquez sur le bouton "toggle" à gauche du nom pour l'**activer**
   (par défaut, `DAGS_ARE_PAUSED_AT_CREATION` le laisse en pause).
3. Cliquez sur le bouton ▶ ("Trigger DAG") pour le lancer manuellement.
4. Cliquez sur le DAG puis sur "Graph" pour voir les 4 tâches s'exécuter
   l'une après l'autre, en vert si tout va bien.

### Étape 8 (alternative) — Lancer le pipeline SANS Airflow, juste avec Docker Compose

```bash
docker compose run --rm etl python etl/05_pipeline.py --mode full --year 2022 2023 --dept 75
```

### Étape 9 — Vérifier les données chargées

```bash
docker compose run --rm etl python -c "
import sqlite3
conn = sqlite3.connect('/opt/airflow/data/dw_dvf.db')
print(conn.execute('SELECT COUNT(*) FROM fact_mutation').fetchone())
"
```

Ou directement depuis votre machine hôte (le fichier existe aussi sur
`./data/dw_dvf.db`) avec `sqlite3 data/dw_dvf.db` si vous avez `sqlite3`
installé localement — exactement comme dans le README original.

### Étape 10 — Arrêter le projet

```bash
docker compose down          # arrête et supprime les conteneurs (données conservées)
docker compose down -v       # idem + supprime aussi les métadonnées Airflow (Postgres)
```

---

## 11. Monitoring, logs et gestion des erreurs (objectif 7)

- **Logs métier** : toujours dans `data/logs/pipeline.log` (identique à
  avant), visible depuis votre machine hôte grâce au volume `./data`.
- **Logs Airflow par tâche** : dans l'UI Airflow, cliquez sur une tâche
  puis "Logs" — vous voyez exactement la sortie de cette phase, avec
  horodatage.
- **Table d'audit `etl_audit_log`** : remplie à la fois par
  `05_pipeline.py` (mode CLI) et par `etl/airflow_tasks.py` (mode
  Airflow), dans la même base `dw_dvf.db`. Une seule requête SQL suffit
  pour superviser l'historique, quel que soit le mode de lancement :
  ```sql
  SELECT phase, statut, debut, fin, nb_sortie, message
  FROM etl_audit_log ORDER BY id DESC LIMIT 20;
  ```
- **Retries** : il y a maintenant DEUX niveaux de retry, complémentaires :
  - **Tenacity** (déjà dans votre code, conservé tel quel) : retente une
    requête réseau précise (téléchargement DVF, écriture SQLite) 3 fois
    avec un délai croissant (1s, 2s, 4s) — pour des erreurs transitoires
    fines.
  - **Retries Airflow** (`retries=2, retry_delay=2 minutes` dans
    `default_args` du DAG) : si une TÂCHE ENTIÈRE échoue malgré les
    retries Tenacity (ex: panne réseau prolongée, conteneur redémarré),
    Airflow relance la tâche complète 2 fois, avec 2 minutes d'attente.
- **Alertes** : `dags/dvf_pipeline_dag.py` définit une fonction
  `alert_on_failure`, appelée automatiquement par Airflow si une tâche
  échoue après tous ses retries. Pour l'instant elle écrit dans les logs ;
  le fichier contient un exemple commenté pour brancher une alerte Slack
  (`airflow.providers.slack.notifications.slack`) sans rien casser.
- **Rapport de supervision** : toujours généré dans
  `output/reports/rapport_pipeline_*.txt` quand vous lancez via
  `05_pipeline.py` (CLI ou `docker compose run etl`). Pas généré en mode
  Airflow "4 tâches séparées" — l'UI Airflow remplit ce rôle de tableau de
  bord à la place.

---

## 12. Préparer la future migration SQLite → PostgreSQL (objectif 8)

Rien n'est cassé ni précipité ici — l'objectif de cette étape était
seulement de **ne pas se fermer la porte**. Ce qui a déjà été fait dans ce
sens :

- `etl/config.py` expose `DB_PATH` comme une variable centrale,
  surchargeable via `ETL_DB_PATH` sans toucher au code.
- `04_load.py` isole déjà TOUT l'accès base dans des fonctions dédiées
  (`get_connection`, `load_staging`, `load_dim_commune`, etc.) — c'est
  exactement la structure qu'il faut pour, plus tard, remplacer
  `sqlite3.connect(db_path)` par un `psycopg2.connect(...)` ou un moteur
  SQLAlchemy, SANS toucher au reste du pipeline.

Quand vous serez prêt à migrer (hors-scope de cette étape, à faire
consciemment plus tard) :
1. Ajouter un service `postgres-dw` (un 2ème Postgres, séparé de celui des
   métadonnées Airflow — ne jamais mélanger les deux bases).
2. Remplacer `sqlite3.connect()` par SQLAlchemy dans `get_connection()`.
3. Adapter le DDL : `AUTOINCREMENT` (SQLite) devient `SERIAL`/`IDENTITY`
   (PostgreSQL), `INSERT OR IGNORE`/`ON CONFLICT DO UPDATE` ont une
   syntaxe légèrement différente en PostgreSQL natif (mais très proche).
4. `pandas.read_sql` / `to_sql` fonctionnent déjà avec PostgreSQL via
   SQLAlchemy sans changement côté pandas.

---

## 13. Récapitulatif des commandes essentielles

```bash
# Première installation
cp .env.example .env
docker compose build
docker compose up airflow-init
docker compose up -d

# Usage quotidien
docker compose ps                              # voir l'état des services
docker compose logs -f airflow-scheduler        # suivre les logs du scheduler en direct
docker compose run --rm etl python etl/05_pipeline.py --mode full --year 2022 2023 --dept 75
docker compose down                             # tout arrêter (données conservées)

# Après une modification de requirements.txt uniquement
docker compose build
docker compose up -d --force-recreate
```

---

## 14. Checklist de validation (équivalent de votre checklist d'origine)

- [ ] `docker compose up -d` démarre tous les services en "healthy"
- [ ] `http://localhost:8080` affiche l'UI Airflow, login `airflow`/`airflow` fonctionne
- [ ] Le DAG `dvf_pipeline` apparaît dans la liste, activé, et se déclenche manuellement sans erreur
- [ ] Les 4 tâches passent en vert dans la Graph View
- [ ] `docker compose run --rm etl python etl/05_pipeline.py --mode full --year 2022 --dept 75` fonctionne sans Airflow
- [ ] Une 2ème exécution en `--mode incremental` ne double pas les données (comportement hérité, inchangé)
- [ ] `fact_mutation` contient au moins 10 000 lignes (`sqlite3 data/dw_dvf.db "SELECT COUNT(*) FROM fact_mutation;"`)
- [ ] `etl_audit_log` trace les 4 phases, qu'on lance via Airflow ou en CLI
- [ ] `output/rejets_clean.csv` contient toujours une colonne `motif_rejet`
