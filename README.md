<div align="center">

# Energy Demand Forecasting Platform

**De la donnée électrique à l’aide à la décision**

Plateforme académique pour suivre, analyser et estimer la demande électrique en Grande-Bretagne à partir des observations réelles d’Elexon.

**Data Engineering · Business Intelligence · Machine Learning · Gouvernance**

[Présentation](#présentation) · [Architecture](#architecture) · [Installation](#installation-et-premier-démarrage) · [Validation](#validation) · [Livrables](#livrables-académiques)

*Projet de matière — Processus décisionnel Big Data · Année universitaire 2026/2027*

</div>

---

## Présentation

La demande électrique varie selon les heures, les jours et les saisons. Comprendre ces variations aide à identifier les périodes de forte charge et à préparer les besoins à venir.

Ce projet relie la collecte de données publiques à leur restitution dans **Gridline**, une interface React interactive. Deux chemins d’acquisition, batch et streaming par interrogation REST, alimentent un lakehouse contrôlé, un entrepôt PostgreSQL et des modèles de prévision. Les indicateurs conservent leur provenance, leur couverture et leur date d’observation.

**Question métier :** comment suivre la demande observée en Grande-Bretagne et estimer son évolution sur les prochaines 24 heures pour éclairer la planification ?

La plateforme fournit une aide à l’analyse. Elle ne pilote pas le réseau électrique et ses prévisions restent expérimentales. Le périmètre réalisé et les preuves de validation sont détaillés dans [STATUS.md](STATUS.md).

## Aperçu de l’interface

![Gridline — observations et analyse de la demande électrique](reports/assets/react-overview-2026-12-31.png)

*Capture réelle du 31 décembre 2026. Les valeurs affichées correspondent à la période sélectionnée et à l’état des données lors de la capture.*

| Vue | Utilité |
| --- | --- |
| **Overview** | Dernière demande observée, moyenne, pic, couverture, courbe avec zoom, profil horaire et heatmap. |
| **Forecasting** | Estimations publiées, couverture, origine du modèle, diagnostic des entrées et évaluation sur observations réelles. |
| **Demand analytics** | Exploration historique avec périodes prédéfinies, dates personnalisées et tableaux paginés. |
| **Decision cube** | Analyse selon treize niveaux temporels et export des résultats. |
| **Data quality** | Complétude des journées, unicité des faits et historique des traitements. |
| **Platform monitoring** | Sondes de services, états inconnus ou périmés et journal des exécutions. |
| **Data catalog** | Recherche de ressources, dictionnaire des champs et relations amont déclarées. |

Les filtres historiques suivent le calendrier de Londres, y compris les journées de 46 ou 50 demi-heures lors des changements d’heure. Les courbes conservent les ruptures de données. Le rafraîchissement de l’écran relit l’API ; il ne lance ni collecte, ni entraînement, ni inférence.

[Découvrir l’interface et ses interactions →](docs/react-dashboard.md)

## Données et indicateurs

La source utilisée est **Actual Total Load (ATL)**, publiée par Elexon via l’API BMRS :

```http
GET https://data.elexon.co.uk/bmrs/api/v1/demand/actual/total
```

Le collecteur transmet des bornes temporelles pour récupérer les observations. Les réponses originales sont archivées avec leurs empreintes et leurs manifests avant normalisation.

- **Grain métier :** une observation de demande par demi-heure, identifiée par le dataset et l’instant UTC.
- **Puissance :** demande observée en MW ; certains graphiques utilisent les GW pour la lisibilité.
- **Énergie estimée :** somme des puissances disponibles multipliées par 0,5 heure, en MWh.
- **Couverture :** proportion de créneaux observés parmi les créneaux attendus ; elle ne mesure pas la précision du modèle.
- **Révisions :** sélection de la publication la plus récente, avec départage déterministe.

Aucune valeur manquante n’est remplacée par zéro ou interpolée. Les données collectées, modèles entraînés et checkpoints locaux ne sont pas livrés dans Git : un clone démarre sans historique ni expérience MLflow.

[Contrat de données →](docs/data-contract.md)

## Architecture

L’architecture s’inspire de **Lambda** pour les chemins batch et streaming, et de **Medallion** pour la séparation Bronze, Silver et Gold.

```mermaid
flowchart TD
    E["Elexon · API REST ATL"] --> B["Python · collecte batch"]
    E --> N["NiFi · interrogation périodique"]
    N --> K["Kafka"]
    K --> P["Pont Python · Spark Structured Streaming"]
    B --> BR["Bronze · sources et preuves sur MinIO"]
    P --> BR
    BR --> SI["Silver · Spark, Delta Lake et Great Expectations"]
    SI --> GO["Gold · agrégats horaires, journaliers et hebdomadaires"]
    SI --> W["PostgreSQL · faits, cube et prévisions"]
    GO -. "contrôle des agrégats à la livraison" .-> W
    W --> M["Spark MLlib · entraînement et inférence"]
    M --> W
    M -. "expériences et artefacts" .-> ML["MLflow"]
    W --> A["FastAPI · accès en lecture seule"]
    A --> R["React / TypeScript · Gridline via Nginx"]
    AF["Airflow · traitements finis"] -. "collecte et livraison" .-> B
    AF -. "évaluation et inférence" .-> M
    W --> G["Grafana · supervision et alertes"]
```

**Bronze** conserve les sources et les preuves. **Silver** contrôle, normalise et déduplique les observations ; les lignes invalides vont en quarantaine. **Gold** produit les agrégats métier. Le chargement transactionnel vers PostgreSQL vérifie la concordance des données avant publication.

Le streaming utilise des interrogations REST périodiques, des micro-lots et des checkpoints. L’adaptateur IRIS n’est pas implémenté. Les processus streaming permanents sont démarrés séparément des tâches finies d’Airflow.

[Architecture détaillée →](docs/architecture.md) · [Traitement et conformité →](docs/conformite-professeur.md)

## Stack technique

| Couche | Technologies |
| --- | --- |
| Collecte et transport | Python, API Elexon BMRS, Apache NiFi, Apache Kafka |
| Traitement et qualité | Apache Spark / Structured Streaming, Delta Lake, Great Expectations |
| Stockage et décisionnel | MinIO, Parquet, PostgreSQL, SQL `GROUPING SETS` |
| Machine Learning | Spark MLlib, régression linéaire, forêt aléatoire, baselines temporelles, MLflow |
| API et interface | FastAPI, React, TypeScript, Recharts, TanStack Query, Nginx |
| Orchestration et supervision | Apache Airflow, Grafana |
| Exécution et validation | Docker Compose, Python 3.11, Java 17, Node.js 24, pytest, Vitest |

Les versions sont consignées dans les fichiers de dépendances verrouillées, `frontend/package-lock.json` et les images du fichier Compose. Le déploiement local cible Apple Silicon / ARM64.

## Installation et premier démarrage

### Prérequis

- Git et Docker Desktop démarré, avec Docker Compose.
- Python **3.11**, Java **17** et `make` pour les traitements sur l’hôte.
- Node.js **24** pour développer ou tester le frontend sur l’hôte ; la construction Docker fournit son propre environnement Node.
- Un accès réseau pour les images, dépendances Python/npm, connecteurs Maven et réponses Elexon.

### 1. Préparer le projet

Depuis un nouveau clone :

```sh
git clone https://github.com/ykuojee/EnergyDemand_Platform.git
cd EnergyDemand_Platform
cp .env.example .env
make setup
make setup-compliance
```

Adapter les ports et identifiants dans `.env`. Si le fichier existe déjà, conserver la configuration locale. Les valeurs d’exemple sont destinées à la démonstration locale ; `.env` est ignoré par Git.

Compose lit `.env` automatiquement. Pour les commandes Python et Make exécutées sur l’hôte, charger la même configuration dans le terminal :

```sh
set -a
. ./.env
set +a
```

### 2. Initialiser les services et le stockage

```sh
make up
PYTHONPATH=src .venv/bin/python -m energy.bootstrap
make dashboard-up
```

L’initialisation crée les schémas, rôles et buckets nécessaires sans insérer de données d’exemple.

Ouvrir **[Gridline](http://127.0.0.1:18502/)** et la **[documentation interactive FastAPI](http://127.0.0.1:18081/docs)**. Les ports ci-dessus sont ceux de `.env.example`.

### 3. Charger un premier lot réel

```sh
make backfill PYTHON=.venv/bin/python START=2025-01-01 END=2025-01-08
make bronze
make delta-watch ONCE=1
```

Le collecteur archive les réponses réelles. Le worker exécute le parcours Delta, les contrôles qualité, les comparaisons et la livraison PostgreSQL. Lire les sorties pour distinguer une livraison réussie, des entrées inchangées ou un échec. Le premier démarrage Spark peut télécharger des dépendances Maven.

Cette courte collecte permet d’explorer les observations ; elle ne suffit pas à reproduire le backtest annuel ou à fournir toutes les caractéristiques nécessaires aux prévisions.

### 4. Activer les composants complémentaires

```sh
make up-ml
make up-monitoring
make up-orchestration
```

| Service | Adresse locale par défaut |
| --- | --- |
| React Gridline | http://127.0.0.1:18502/ |
| FastAPI / Swagger | http://127.0.0.1:18081/docs |
| Grafana | http://127.0.0.1:13000/ |
| Airflow | http://127.0.0.1:18080/ |
| MLflow | http://127.0.0.1:15000/ |
| MinIO Console | http://127.0.0.1:19001/ |
| NiFi, après `make up-nifi` | https://127.0.0.1:18443/nifi/ |

Les identifiants configurables sont locaux. Sur la machine de démonstration, MLflow utilise le port **15001** pour éviter un conflit ; adapter ensemble `MLFLOW_PORT` et `MLFLOW_TRACKING_URI` si nécessaire.

Le démarrage des services ne lance pas automatiquement le flux NiFi ni l’entraînement. Pour poursuivre :

- [Installer et démarrer le parcours NiFi → Kafka → Spark](docs/nifi.md).
- [Livrer automatiquement les nouveaux lots](docs/continuous-delivery.md).
- [Entraîner et comparer les modèles](docs/ml.md).
- [Publier les prévisions d’un run MLflow réel](docs/forecast-publication.md).
- [Configurer le DAG de prévision toutes les 30 minutes](docs/forecast-automation.md).

Les DAGs sont initialement en pause. Le DAG `energy_forecast_halfhourly` nécessite un modèle réel choisi explicitement via `ENERGY_FORECAST_RUN_ID`. Les identifiants des expériences de la machine de démonstration ne sont pas recréés par un clone.

## Validation

### Tests hors réseau par défaut

Après installation des dépendances :

```sh
make test
```

Pour le frontend, depuis `frontend/` :

```sh
npm ci
npm test
npm run build
npm run format:check
```

Les tests unitaires utilisent des fixtures identifiées comme synthétiques. Ils n’alimentent pas l’entrepôt avec de fausses observations Elexon. L’installation des dépendances nécessite le réseau, contrairement à l’exécution des tests unitaires.

### Contrôles Spark et intégration

```sh
make test-spark
make test-compliance
make test-ml
make test-postgres
```

Ces suites ont des prérequis distincts : Java/Spark, environnement `.venv-compliance`, services PostgreSQL/MinIO ou connecteurs Maven selon le scénario. Consulter le [guide de reproduction](docs/runbook.md) avant leur exécution. Les tests de panne, de reprise et d’installation isolée sont explicites et séparés des tests par défaut.

### Résultats documentés

| Contrôle | Résultat enregistré | Périmètre / date |
| --- | --- | --- |
| Tests unitaires Python | 117 réussis | Dernier contrôle documenté, 31/12/2026 |
| Tests React | 16 réussis hors réseau | Interface React, 31/12/2026 |
| Tests Spark de caractéristiques | 7 réussis | Profil de prévision, 31/12/2026 |
| Tests PostgreSQL ciblés | 11 réussis | Contrôle du 29/12/2026 |
| Livraison Delta | 18 092 observations, zéro quarantaine, 9 contrôles GX réussis | Scénario streaming, 31/12/2026 |
| Test fonctionnel d’une heure | 62 relevés, 12 critères validés, 2 cycles Airflow réussis | Avant migration React, 31/12/2026 |
| Reprise streaming | Deux réponses identiques de 77 messages ; reprise du pont et du checkpoint Spark | Scénario distinct, 31/12/2026 |

Ces résultats sont des contrôles datés, pas un badge CI ni une garantie sur toute installation. Les 154 messages du test streaming ne représentent pas 154 nouvelles observations distinctes. Les preuves détaillées et leurs conditions figurent dans [STATUS.md](STATUS.md), le [test d’une heure](docs/one-hour-validation.md) et le [scénario de reprise](docs/streaming-recovery.md).

## Machine Learning : résultats et interprétation

Le profil `weekly_calendar` associe les observations exactes à cible −48 h et −168 h au calendrier cyclique londonien. Les publications des caractéristiques doivent être connues au plus tard à cible −24 h. Les modèles sont comparés sur les mêmes exemples éligibles, sans imputation.

**Expérience rétrospective du 28 décembre 2026 — observations 2025 :**

| Méthode | MAE de validation pondérée | MAE de la période finale |
| --- | ---: | ---: |
| Baseline à −48 h | 3 034,20 MW | 3 068,30 MW |
| Baseline hebdomadaire | 2 573,55 MW | 2 777,42 MW |
| Régression linéaire | **2 433,66 MW** | **2 446,92 MW** |
| Forêt aléatoire | 2 714,63 MW | Non évaluée sur la période finale |

Sur **2 871 exemples finaux**, la régression réduit la MAE de **11,90 %** par rapport à la baseline hebdomadaire. L’historique 2025 utilisé contient 17 491 observations sur 17 520 créneaux, soit 99,83 % de couverture.

La période finale a déjà été examinée pendant le développement et le snapshot ne reconstitue pas intégralement les révisions connues à chaque origine historique. Ces résultats ne constituent donc pas une validation prospective indépendante. Le modèle n’est pas promu pour un usage opérationnel. Les prévisions publiées peuvent être partielles lorsque leurs entrées historiques manquent ; le contrôle du 31 décembre exposait **21 estimations sur 48 créneaux**.

[Protocole, métriques et commandes de reproduction →](docs/ml.md)

## Organisation du dépôt

```text
.
├── src/energy/        # Collecte, traitements, entrepôt, ML, API et supervision
├── frontend/          # Interface React / TypeScript et tests Vitest
├── airflow/dags/      # Orchestration des traitements finis
├── infra/             # Dockerfiles, migrations SQL et provisioning Grafana
├── tests/             # Tests unitaires et scénarios d’intégration
├── scripts/           # Initialisation, vérification et scénarios de validation
├── requirements/      # Dépendances Python et versions verrouillées
├── docs/              # Architecture, contrats et guides de reproduction
├── reports/           # Captures et livrables académiques
├── dashboard/         # Ancienne interface Streamlit, conservée en option
├── docker-compose.yml
├── Makefile
└── STATUS.md          # Avancement et historique des validations
```

Le répertoire local `data/`, les environnements virtuels, les secrets et les dépendances installées sont exclus de Git. Les détails historiques des premiers incréments sont conservés dans la documentation et `STATUS.md`.

## Livrables académiques

| Document | Consultation | Version modifiable |
| --- | --- | --- |
| Rapport — 20 pages | [PDF](reports/livrables_2026-12-31/Rapport_Processus_Decisionnel_Big_Data_Actualise.pdf) | [Word](reports/livrables_2026-12-31/Rapport_Processus_Decisionnel_Big_Data_Actualise.docx) |
| Soutenance — 12 diapositives | [PDF](reports/livrables_2026-12-31/Soutenance_Energy_Actualisee.pdf) | [PowerPoint](reports/livrables_2026-12-31/Soutenance_Energy_Actualisee.pptx) |
| Phases et contributions — 2 pages | [PDF](reports/livrables_2026-12-31/Fiche_Phases_Repartition_Actualisee.pdf) | [Word](reports/livrables_2026-12-31/Fiche_Phases_Repartition_Actualisee.docx) |

Ces fichiers correspondent à la livraison du **31 décembre 2026**.

## Équipe et contributions

| Membre | Responsabilités |
| --- | --- |
| **Daouki Aymane** | Phase 2 : streaming ; phase 3 : traitement, entrepôt et cube ; phase 5 : API, dashboards et monitoring. |
| **Nassim Niema** | Phase 1 : collecte batch ; phase 4 : Machine Learning et prévisions ; gouvernance et catalogue. |
| **Badri Sofia** | Phase 0 : préparation et architecture ; phase 6 : intégration et livraison finale. |

## Documentation et exploitation locale

- [Contrat des observations](docs/data-contract.md) et [cube décisionnel](docs/cube-decisionnel.md).
- [Catalogue](docs/catalogue.md), [Grafana](docs/grafana.md) et [interface React](docs/react-dashboard.md).
- [Installation isolée](docs/clean-install.md), [reproduction des traitements](docs/runbook.md) et [parcours de démonstration](docs/soutenance-demo.md).
- [Publication des prévisions](docs/forecast-publication.md) et [automatisation Airflow](docs/forecast-automation.md).

Les services sont exposés sur `127.0.0.1` pour la démonstration locale. Conserver les volumes et checkpoints pour reprendre les traitements. La qualification documentée porte sur des scénarios locaux ; elle ne démontre ni haute disponibilité, ni passage à grande échelle, ni garantie exactly-once globale. Le catalogue décrit un lignage déclaré et les alertes Grafana n’ont pas de destinataire externe configuré.

Ne pas publier `.env`, de secrets, de modèles privés ou de données sans vérifier les conditions de redistribution applicables. L’ancienne interface Streamlit reste accessible uniquement via le profil optionnel `legacy-dashboard` ; React constitue l’interface principale.
