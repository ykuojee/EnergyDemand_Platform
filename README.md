# Energy Demand Forecasting Platform

Projet académique en construction pour analyser la demande électrique de Grande-Bretagne. La plateforme cible, les décisions et les limites sont décrites dans [l'architecture](docs/architecture.md), le [contrat de données](docs/data-contract.md) et [STATUS.md](STATUS.md). L'interface présente les observations Elexon et les [prévisions expérimentales](docs/forecast-publication.md) d'un modèle Spark MLlib évalué dans [les backtests](docs/ml.md).

## Voir les données dans le tableau de bord

Avec Docker Desktop démarré, Python 3.11 et les dépendances installées avec `make setup`, exécuter :

```sh
make dashboard-up
```

Ouvrir le dashboard **React Gridline** sur <http://127.0.0.1:18502> ; la documentation interactive de l'API est à <http://127.0.0.1:18081/docs>. Les ports sont configurables avec `ENERGY_DASHBOARD_PORT` et `ENERGY_API_PORT`. La commande démarre PostgreSQL, applique les migrations et crée un compte de lecture dédié avant de construire et démarrer FastAPI et React servi par Nginx. Les identifiants par défaut sont réservés au développement local. Pour des valeurs personnalisées, exporter les mêmes variables dans le shell et les définir dans `.env` pour Compose ; un compte de lecture déjà créé ne change pas automatiquement de mot de passe. Le [guide React](docs/react-dashboard.md) décrit les sept vues, les tests et le retour à l'ancien Streamlit, conservé en option sur le port 18503.

Les graphiques d'observations présentent les mesures réellement chargées dans PostgreSQL, avec dates, couverture et fraîcheur. Les périodes sans collecte restent manquantes. La rubrique Forecasting, en deuxième position, présente séparément les estimations expérimentales publiées, leur couverture et leur expiration. Le démarrage du dashboard ne lance ni collecte ni génération ; une base vide reste vide. Pour produire un nouveau lot, suivre le [guide de publication](docs/forecast-publication.md).

Le guide d'[actualisation automatique locale](docs/continuous-delivery.md) décrit `make delta-watch` : il surveille les lots confirmés et enchaîne les couches Delta, les contrôles Great Expectations et le chargement PostgreSQL. Il doit être démarré explicitement avec les processus de collecte et de streaming. React peut relire automatiquement l'API toutes les 30 secondes ; cette option ne lance aucun traitement de données.

Le [guide d'automatisation des prévisions](docs/forecast-automation.md) décrit le DAG Airflow toutes les 30 minutes, les scores prospectifs figés et les cinq alertes Grafana. Le scheduler exécute collecte REST, livraison Delta, évaluation et inférence avec un modèle choisi explicitement. Cette chaîne nécessite les services locaux démarrés ; elle ne constitue pas une promotion du modèle.

Pour vérifier un démarrage avec des volumes neufs et un runtime Python conteneurisé, utiliser le [scénario d'installation isolée](docs/clean-install.md) : `python3 scripts/clean_install.py`. Il emploie un autre projet Compose, d'autres ports et des volumes distincts, puis arrête ses propres services sans supprimer les preuves ni les données.

Après sa réussite, `python3 scripts/verify_optional_services.py --project <nom-du-projet-isolé>` étend ce scénario à NiFi, au scheduler Airflow et à MLflow sur leurs propres volumes neufs. Les options réseau, la reprise et la vérification de persistance sont décrites dans le même guide.

## Premier incrément : collecte REST locale

Prérequis : Python 3.11, Java 17, Docker Desktop et accès réseau. Depuis la racine :

```sh
make setup
make test
make test-spark
make up
make backfill START=2025-01-01 END=2025-01-02
make backfill START=2025-01-01 END=2025-01-02
make bronze
make bronze
make silver
make silver
make down
```

Les réponses JSON sont enregistrées sous `data/staging/raw`, adressées par SHA-256, avec manifests et checkpoints locaux. La deuxième commande saute les fenêtres déjà validées ; `PYTHONPATH=src python3.11 -m energy.ingestion.backfill --start 2025-01-01 --end 2025-01-02 --refresh` redemande les fenêtres pour détecter des corrections. Une fenêtre vide est conservée, non interprétée comme une preuve de disponibilité complète. Le stockage suppose un seul processus écrivain ; il n'est pas encore MinIO, et ne réalise pas de déduplication des observations. Les bornes sont des dates transmises telles quelles à Elexon, espacées de sept jours au maximum ; des observations aux frontières peuvent apparaître dans deux réponses.

`make up` démarre MinIO et Kafka ; `make bronze` copie les réponses et manifests vérifiés dans le bucket `bronze`, en conservant le staging local. `make silver` lit les manifests Bronze, vérifie les checksums et calcule avec Spark une image Parquet canonique dans `silver`, les lignes invalides dans `quarantine` et un rapport de trous dans le manifest. Chaque image reprend tous les manifests disponibles : ce n'est pas une lecture incrémentale. Un manifest n'est écrit qu'après les objets ; une relance vérifie leurs checksums. Un verrou local limite ce traitement à un écrivain pour cette copie du dépôt ; il ne protège pas contre plusieurs machines ou copies concurrentes. Le volume persiste après `make down`. Ports locaux par défaut : 19000 et 19001. Les valeurs `.env.example` sont réservées au développement ; Compose lit `.env` automatiquement, mais pour la commande Python il faut exporter les variables modifiées dans le shell. L'image MinIO est un miroir tiers épinglé par digest ; vérifier sa provenance avant tout usage au-delà de ce projet local. Le [guide de reproduction](docs/runbook.md) explique la vérification du snapshot et ses limites.

Kafka écoute sur `127.0.0.1:19092`. Pour un traitement Spark continu, lancer `make structured` dans un terminal, puis `make stream MODE=replay FILE=chemin/vers/une/reponse.json` dans un autre. `make structured ONCE=1` traite les messages disponibles puis s'arrête ; `make stream MODE=polling` interroge périodiquement REST. `Ctrl-C` arrête les processus continus. Le premier démarrage Spark télécharge le connecteur officiel Spark Kafka 3.5.7 et ses dépendances Maven dans `data/ivy`.

Le flux Spark conserve les messages bruts dans Bronze avant validation, envoie les messages invalides en quarantaine et DLQ, et sépare les observations réelles et replay en staging. Replay marque `is_simulated=true`. Chaque micro-lot terminé publie un manifest immuable ; `make reconcile` combine les seuls lots réels confirmés avec le batch dans un nouveau snapshot Silver, en conservant la dernière révision par clé métier. Les lots replay et incomplets ne sont pas intégrés. Chaque snapshot est indépendant : utiliser son manifest, sans concaténer les snapshots successifs.

Après `make structured`, exécuter `make watermark MODE=real` pour la vue réelle ou `make watermark MODE=replay` pour la vue simulée ; ajouter `ONCE=1` pour traiter les fichiers disponibles puis arrêter. Le délai par défaut est de 24 heures, modifiable avec `HOURS`. Les vues utilisent des checkpoints séparés et dédupliquent une version identique par dataset, instant et hash ; une révision distincte est conservée. Les données dépassant le watermark peuvent être écartées de cette vue dérivée, mais restent dans Bronze et dans les lots utilisés par `make reconcile`. Les métriques Spark indiquent le nombre de lignes écartées et de doublons.

Le checkpoint Kafka Spark local se trouve dans `data/checkpoints/structured-v1` ; il doit être conservé avec le volume Kafka. Les checkpoints et sorties Parquet des vues watermark doivent également être sauvegardés ensemble. `make watermark-restore` restaure leurs fichiers d'entrée sauvegardés dans MinIO ; il ne restaure ni l'état du checkpoint ni les sorties Parquet. Le traitement suppose un seul écrivain local et une époque Kafka stable (`STREAM_EPOCH`, défaut `local-v1`). Ne pas réinitialiser le topic ou le volume Kafka en conservant la même époque : les anciens offsets pourraient désigner d'autres messages. Les écritures de staging sont idempotentes par coordonnées Kafka en cas de reprise, mais le modèle reste au moins une fois ; la DLQ peut contenir des doublons après panne. Le polling republie volontairement la fenêtre de recouvrement ; ne pas compter les messages bruts comme des observations distinctes. IRIS n'est pas implémenté. L'ancien `make sink` reste un consommateur indépendant pour le stockage brut.

Pour surveiller automatiquement les nouveaux lots réels, lancer `make reconcile-watch` dans un processus séparé. Il vérifie les manifests toutes les 60 secondes par défaut (`INTERVAL=...` pour modifier), ignore les lots uniquement replay et réutilise le snapshot précédent si les entrées sont inchangées. Le dernier snapshot réussi est enregistré dans `data/checkpoints/reconcile-worker/state.json`. Le service doit rester actif pour continuer la surveillance ; il n'est pas encore démarré automatiquement par Docker ou Airflow.

Un premier parcours d'ingestion avec NiFi est disponible et a été testé avec une réponse Elexon réelle. Sa configuration, les commandes de démarrage et ses limites sont décrites dans le [guide NiFi](docs/nifi.md).

Pour consulter les expériences MLflow locales : `make up-ml`, puis ouvrir `http://127.0.0.1:15000`. Les résultats, limites et commandes de reproduction sont décrits dans le [guide ML](docs/ml.md).

## Gold, PostgreSQL et Airflow

`make up` démarre PostgreSQL, MinIO et Kafka sur les interfaces locales ; `make migrate` applique les migrations PostgreSQL non encore exécutées. À partir d'un identifiant Silver vérifié, `make gold SNAPSHOT=<id>` publie les agrégats horaires, journaliers et hebdomadaires dans MinIO, et `make warehouse-load SNAPSHOT=<id>` charge PostgreSQL. Le détail des couvertures, des tests et de la vérification Gold/PostgreSQL se trouve dans le [guide de reproduction](docs/runbook.md).

`make up-orchestration` construit et démarre le profil Airflow local, puis applique les migrations. Deux DAGs sont disponibles : `energy_manual_backfill` et `energy_hourly_refresh`. Ils sont créés en pause ; le parcours horaire doit être activé explicitement pour être planifié. Le streaming reste indépendant d'Airflow. L'interface Airflow est liée à `127.0.0.1:18080` par défaut. Ce profil emploie SQLite et `SequentialExecutor` pour la démonstration locale, avec des identifiants de développement ; il n'est pas configuré pour une mise en production.

Ne pas publier `.env` ni les secrets IRIS. Les données collectées ne sont pas fournies avec le dépôt ; vérifier les conditions Elexon avant redistribution.
