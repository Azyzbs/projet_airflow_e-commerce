# Projet Airflow E-commerce

Pipeline de données e-commerce automatisé avec **Git, Jenkins, Airflow, MongoDB et Docker**.

Le projet lit un fichier de ventes (dataset Olist), contrôle la qualité des données,
calcule des indicateurs métier (KPI) et stocke les résultats dans MongoDB.
Le tout est orchestré par Airflow et automatisé par une pipeline Jenkins.

## Architecture

```
Développeur → Git → Jenkins → Airflow → MongoDB
```

- **Git** : versionnement du code (branches `main` et `dev`)
- **Jenkins** : CI/CD (tests, validation, déploiement et déclenchement du DAG)
- **Airflow** : orchestration du traitement des données
- **MongoDB** : stockage des métriques
- **Docker** : conteneurisation de tous les services

## Structure du projet

```
airflow-ecommerce-project/
├── dags/
│   └── ecommerce_sales_pipeline.py   # DAG Airflow
├── tests/
│   └── test_pipeline.py              # Tests pytest
├── data/
│   └── dataset.csv                   # Données fusionnées (Olist)
├── scripts/
│   ├── prepare_dataset.py            # Fusion des CSV Olist
│   └── check_mongodb.py              # Vérification MongoDB
├── docker/                           # Dockerfiles Airflow et Jenkins
├── Jenkinsfile                       # Pipeline CI/CD
├── requirements.txt                  # Dépendances Airflow
├── requirements-ci.txt               # Dépendances pour les tests (CI)
└── docker-compose.yml                # Services Docker
```

## Le dataset

Dataset **Olist Brazilian E-Commerce**. Les fichiers CSV bruts sont fusionnés par
`scripts/prepare_dataset.py` en un seul `data/dataset.csv` avec les champs :

`order_id, date, produit, quantite, prix, montant, region, client`

## Le DAG `ecommerce_sales_pipeline`

Étapes principales :

1. Attente du fichier CSV (`FileSensor`)
2. Vérification de l'existence et du contenu du fichier
3. Contrôle de la qualité des données
4. Branchement (`BranchPythonOperator`) selon la validité
5. Chargement des données
6. Calcul des indicateurs métier (transmis via XComs)
7. Tâches d'analyse dynamiques par catégorie
8. Génération d'un rapport final
9. Stockage des métriques dans MongoDB

### Indicateurs calculés

Nombre de commandes, nombre de clients, chiffre d'affaires, panier moyen,
top 10 des produits, CA par catégorie, CA par région, évolution mensuelle,
lignes valides / rejetées.

## Stockage MongoDB

- Base : `ecommerce_analytics`
- Collection : `sales_metrics`

Chaque exécution du DAG insère un document avec le statut (`success`, `failed`
ou `partial`) et tous les indicateurs.

## Lancer le projet

```bash
cd airflow-ecommerce-project
docker compose up -d
```

Accès aux interfaces :

| Service  | URL                      | Identifiants  |
|----------|--------------------------|---------------|
| Airflow  | http://localhost:8080    | admin / admin |
| Jenkins  | http://localhost:8081    | admin         |
| MongoDB  | localhost:27018          | -             |

## Pipeline Jenkins

La pipeline (`Jenkinsfile`) contient 7 étapes :

1. **Checkout** – récupération du code
2. **Install dependencies** – installation des dépendances
3. **Run tests** – tests avec pytest
4. **Validate DAG** – validation syntaxique du DAG
5. **Deploy DAG** – déploiement vers Airflow
6. **Trigger DAG** – déclenchement du DAG
7. **Verify MongoDB** – vérification des données stockées

## Tests

```bash
pytest tests/
```
