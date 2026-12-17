# Walmart Retail Data Platform : pipeline dbt, PostgreSQL, Neon, Databricks et Airflow

Projet personnel de data engineering de bout en bout autour d'un jeu de données retail Walmart. J'y ai construit une chaîne de traitement complète, des tables PostgreSQL sources jusqu'à un modèle de faits des commandes prêt pour l'analyse, avec des transformations SQL versionnées dans dbt et une orchestration automatique avec Airflow sous Docker.

## Objectifs

- Structurer un pipeline retail en architecture Medallion (Bronze, Silver, Gold).
- Nettoyer, transformer et rapprocher les données avec dbt et SQL.
- Appliquer à dbt une consolidation pilotée par configuration, dans la continuité des frameworks ETL pilotés par métadonnées que j'utilise en entreprise.
- Mettre en place des tests de qualité et une historisation par snapshots.
- Orchestrer l'ensemble avec Apache Airflow sous Docker Compose.
- Intégrer PostgreSQL, Databricks et AWS S3.

## Stack technique

| Domaine | Technologies | Utilisation dans le projet |
| --- | --- | --- |
| Langages | SQL, Python (UV) | Transformations, scripts et DAGs |
| Source | PostgreSQL hébergé sur Neon | 6 tables relationnelles à intégrer |
| Plateforme de données | Databricks, Unity Catalog, Delta Lake | Couche Bronze et stockage des tables analytiques |
| Cloud | AWS S3, IAM | Bucket relié à Databricks via External Locations |
| Transformation | dbt | Modèles, sources, tests, macros, snapshots, documentation et lineage |
| Orchestration | Apache Airflow | DAGs et gestion des dépendances entre tâches |
| Conteneurisation | Docker, Docker Compose | Environnement Airflow et dbt reproductible |
| Versionnement | Git, GitHub | Suivi du code |

## Architecture

1. **Source :** 6 tables PostgreSQL sur Neon (customers, employees, orders, order_items, products, stores), importées vers Databricks.
2. **Bronze (Databricks) :** réception des données brutes. Cette couche est gérée côté Databricks, elle n'a donc pas de dossier de modèles dans le dépôt dbt.
3. **Silver T (silver technique) :** une transformation par table bronze (nettoyage, typage, renommage).
4. **Silver B (silver business) :** consolidation des 6 tables de Silver T en une table large (OBT, One Big Table), générée à partir d'une configuration.
5. **Gold :** sous-modèles intermédiaires de type `ephemeral`, puis table de faits `fact_orders` pour l'analyse des commandes.
6. **Airflow :** exécution automatique des traitements et des tests, dans l'ordre des dépendances.


<img width="1256" height="598" alt="AdobeExpressPhotos_686b4ae790634cadba7c9f30ffd44603_CopyEdited" src="https://github.com/user-attachments/assets/6be6b0bb-6e72-40b9-bbcb-fa44d491176d" />



## Consolidation pilotée par configuration

Le modèle `obt_b.sql` ne contient pas de jointures écrites à la main. Une liste de configuration Jinja décrit chaque table à intégrer : son nom, ses colonnes (avec leurs alias), son alias de jointure et sa condition de jointure. Le modèle parcourt cette liste pour générer le SELECT et les LEFT JOIN.

Pour intégrer une nouvelle table, j'ajoute une entrée à la configuration sans toucher à la logique du modèle.

## Modélisation dbt

| Couche | Dossier | Rôle | Modèles |
| --- | --- | --- | ---: |
| Silver T | `models/silver_t/` | Transformation de chaque entité | 6 |
| Silver B | `models/silver_b/` | Consolidation pilotée par configuration (OBT) | 1 |
| Gold, intermédiaires | `models/gold/ephemeral/` | Sous-modèles réutilisables (`ephemeral`, sans table physique) | 5 |
| Gold, faits | `models/gold/fact/` | Table de faits des commandes | 1 |
| Total | | Modèles SQL dbt | 13 |

Les modèles `ephemeral` sont injectés comme sous-requêtes et ne créent pas de table physique. Le nombre de tables ou de vues effectivement créées dépend donc des matérialisations configurées : 8 tables, 8 vues (en excluant les 6 tables du modèle bronze) et 5 tables éphémères.

Détail des modèles :

- Silver T : `customers_t`, `employees_t`, `orders_items_t`, `orders_t`, `products_t`, `stores_t`.
- Silver B : `obt_b`.
- Gold : `eph_customers`, `eph_employees`, `eph_orders`, `eph_products`, `eph_stores` et `fact_orders`.

Autres composants :

- 5 snapshots dbt (clients, employés, commandes, produits, magasins) pour historiser les évolutions.
- Test SQL personnalisé `tests/test_obt.sql`, plus les tests déclarés dans les fichiers YAML : 2.
- Sources déclarées dans `models/source/sources.yaml`.
- Macro `generate_schema_name.sql` pour piloter les schémas cibles.
- Documentation et lineage générés avec dbt docs.

## Orchestration

Les DAGs Airflow (`dags/orchestrate.py` et `dags/test.py`) lancent automatiquement les traitements dbt et leurs tests, avec la gestion des dépendances entre tâches. L'environnement tourne sous Docker Compose, ce qui le rend reproductible d'une machine à l'autre.


## Structure du dépôt

```text
Projet-Data-Engineering-End-To-End-Retail-Walmart-/
├── README.md
└── airflow_dbt_project/
    ├── docker-compose.yaml
    ├── dockerfile
    ├── requirements.txt
    ├── config/
    │   └── airflow.cfg
    ├── dags/
    │   ├── orchestrate.py
    │   └── test.py
    └── walmart/
        ├── dbt_project.yml
        ├── profiles.yml
        ├── models/
        │   ├── source/
        │   ├── silver_t/       # 6 modèles
        │   ├── silver_b/       # 1 modèle
        │   └── gold/
        │       ├── ephemeral/  # 5 modèles
        │       └── fact/       # 1 modèle
        ├── snapshots/
        ├── tests/
        ├── macros/
        ├── analyses/
        └── seeds/
```

## Exécution locale

### Prérequis

- Git, Docker et Docker Compose.
- Des accès à la base PostgreSQL (Neon) et à Databricks.
- Les variables d'environnement et connexions renseignées localement, sans jamais les publier.

### Cloner le dépôt

```bash
git clone https://github.com/ibeall-dev/Projet-Data-Engineering-End-To-End-Retail-Walmart-.git
cd Projet-Data-Engineering-End-To-End-Retail-Walmart-/airflow_dbt_project
```

### Démarrer l'environnement Airflow

```bash
docker compose up -d --build
docker compose ps
```

Pour arrêter les services :

```bash
docker compose down
```

### Exécuter dbt

Depuis `airflow_dbt_project/walmart`, après configuration du profil :

```bash
dbt debug
dbt run
dbt test
```

## Sécurité

Aucun identifiant n'est versionné. Les accès (Databricks, PostgreSQL, AWS) passent par des variables d'environnement. Avant chaque commit, je vérifie `profiles.yml`, `airflow.cfg`, les DAGs et les fichiers Docker.

## Limites et pistes d'amélioration

[Deux ou trois points réels, par exemple : chargement incrémental, alertes en cas d'échec d'un DAG, tests supplémentaires sur la table consolidée, captures d'écran d'exécution dans le README.]

## Auteur

Projet personnel d'Ibrahim Kane ([ibeall-dev](https://github.com/ibeall-dev)), réalisé pour pratiquer le data engineering moderne de bout en bout.
