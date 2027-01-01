# Adaptation aux exigences du professeur

L'architecture retenue est Lambda : un chemin batch historique et un chemin de streaming Kafka alimentent des données réconciliées. Le pipeline existant reste opérationnel pendant la migration ; il ne faut pas présenter cette migration comme terminée.

## Premier contrôle Great Expectations

Installer l'environnement optionnel isolé :

```sh
make setup-compliance
make test-compliance
```

L'environnement est séparé du dashboard car Great Expectations 1.8.0 et celui-ci figent des versions différentes d'Altair. L'installation et les tests ont réussi sur l'hôte ; la réinstallation à partir du fichier de versions figées reste à vérifier. Pour traiter les données Bronze batch locales après démarrage de MinIO :

```sh
PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.snapshot --quality-gx
```

Ajouter `--include-stream` pour inclure les lots réels de streaming confirmés. Le candidat normalisé est vérifié avant écriture des objets Silver ; si un contrôle échoue, aucun manifest Silver n'est publié. Les résultats sont inclus dans le manifest. Les lignes rejetées par la normalisation restent en quarantaine ; les contrôles ne sont pas une preuve de couverture complète. L'option GX n'est pas activée par défaut dans les anciens points d'entrée Parquet ; le DAG Delta applique sa propre validation GX obligatoire.

## Delta et suite

Un test local isolé a écrit et relu une table Delta 3.3.2 avec Spark 3.5.7. Il s'exécute explicitement ainsi et peut télécharger des JAR Maven au premier lancement :

```sh
RUN_DELTA_TEST=1 PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_delta_local.py
```

Un second test opt-in utilise un bucket temporaire MinIO et le supprime après le test :

```sh
RUN_DELTA_MINIO_TEST=1 PYTHONPATH=src .venv-compliance/bin/pytest -q tests/integration/test_delta_minio_live.py
```

Le pilote `energy.processing.delta_silver` copie un snapshot Silver approuvé par GX dans une nouvelle table Delta sur MinIO. Il vérifie les checksums du snapshot avant lecture, la qualité approuvée, le nombre de lignes, puis compare toutes les lignes source et cible dans les deux sens. Il ne remplace pas les consommateurs existants et refuse d'écraser une table existante. Le bucket `delta-lake` doit déjà exister :

```sh
PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.delta_silver --snapshot <id-du-snapshot>
```

Le pilote a traité 1 439 lignes réelles du snapshot batch `ecc8fdda48bacedd45c54aa964a5d97bce87dcf53e23199de73073e87fcc2dea`. Les commandes Delta participantes utilisent désormais un verrou consultatif de session PostgreSQL partagé par l’hôte et Airflow ; les anciens traitements Parquet ne l’utilisent pas. Un seul écrivain Delta est autorisé. Ce verrou ne protège pas contre les écrivains non participants ni ne constitue un mécanisme de fencing après perte de connexion. Une publication interrompue peut laisser des objets à examiner ; le code ne les efface pas automatiquement. Le mode S3 de Delta documente aussi la restriction à un seul pilote écrivain pour les garanties transactionnelles ; MinIO n'a pas été validé pour d'autres scénarios.

Le pilote Gold relit Silver Delta, compare ses lignes au snapshot source vérifié, puis calcule les tables horaires, journalières et hebdomadaires. Il compare chaque table Delta relue avec les agrégats calculés indépendamment à partir du snapshot source et publie un manifest uniquement après les trois comparaisons. Une destination déjà occupée est refusée : une exécution interrompue doit être examinée avant toute reprise.

```sh
PYTHONPATH=src .venv-compliance/bin/python -m energy.processing.delta_gold --snapshot <id-du-snapshot>
```

Sur le snapshot batch cité plus haut, les comparaisons ont réussi pour 721 heures, 31 jours et 5 semaines. Le manifest identifie le snapshot et le hash de la transformation. Les trois tables ne forment pas une transaction atomique commune : seuls les ensembles avec manifest final doivent être considérés comme vérifiés. Les consommateurs actuels restent sur l'ancien parcours.

## Pilote Bronze Delta

Le pilote copie les octets exacts des réponses batch référencées par un manifest, des messages Kafka bruts stockés par Spark et des réponses NiFi complètes archivées dans MinIO. Les manifests batch sont conservés avec leurs données et leurs checksums sont vérifiés. Les messages Kafka peuvent inclure des données simulées, invalides ou issues de lots non confirmés : leur présence dans Bronze ne prouve pas leur acceptation en Silver. Les timestamps d'ingestion non disponibles ne sont pas inventés. Les métadonnées et les octets sont comparés dans les deux sens après relecture.

```sh
make delta-bronze
```

Le premier snapshot `591e31fb03c3e2a5ac9b902696eed8ed7d1ee5a1410a0e0835fda90888607f51` contenait 838 enregistrements de fichiers ou receipts : 7 batch, 829 Kafka et 2 réponses NiFi. Il n'incluait pas les marqueurs de commits. La version suivante de la capture ajoute les marqueurs et les fichiers de preuve validés par checksum. Le snapshot `73bb3383be91a9711db8ee1e5caf137eddff1372a9409908e7a42e3132d53d8c` contient 1 384 enregistrements, dont 10 marqueurs et 536 preuves ; ce ne sont pas des observations uniques. Les preuves incluent des résultats de staging, distincts des octets bruts conservés.

## Parcours direct Bronze → Silver → Gold

### Validation sur l'historique élargi du 21 décembre 2026

Une exécution locale manuelle a repris les données disponibles, dont l'année 2025. Bronze `4c162fe2bf263f35557d28ddc975c38dbcac4466e41b4efdf7bfde7fc04b6ba6` contient 1 432 objets et preuves, dont 55 manifests batch. Silver `97e37d3b5ecf11c10398c1959687430efcbac0a9911fcd635fcf9463322d9d09` a produit 17 721 lignes, sans quarantaine, avec neuf contrôles GX réussis. La comparaison ligne à ligne avec le snapshot Parquet vérifié `137a63e0f137d985b32ddb94d7992e225281b65b103a0eb52831d08b60f64e06` a réussi. Gold Delta a calculé et comparé 8 908 heures, 375 jours et 56 semaines ; le chargement transactionnel de 17 721 lignes dans PostgreSQL a réussi. Après chargement, les 375 jours de la référence Gold concordaient avec PostgreSQL et la couverture de 2025 était de 17 491 sur 17 520 demi-heures.

Cette validation porte sur une exécution bornée et manuelle, pas sur une planification Airflow, une installation vierge ou tous les scénarios de panne. L'énumération des sources reste non atomique vis-à-vis des anciens écrivains ; la capture et la préparation chargent des objets en mémoire côté driver. Spark a signalé des tâches volumineuses durant cet essai : ce n'est pas une démonstration de passage à grande échelle.

Silver vérifie l'identité du snapshot et les checksums, sélectionne les références réelles des marqueurs confirmés et les compare aux messages bruts et aux preuves de staging. Les replays et messages non confirmés ne deviennent pas des observations Silver. La normalisation existante déduplique les clés ; neuf contrôles GX doivent réussir avant publication. Les lignes invalides sont conservées dans une table de quarantaine. Un manifest est écrit après relecture et comparaison de Silver et de sa quarantaine.

```sh
make delta-silver-chain BRONZE=<id-bronze>
make verify-delta-silver SILVER_RUN=<id-silver> REFERENCE=<id-snapshot-parquet>
make delta-gold-chain SILVER_RUN=<id-silver> REFERENCE=<id-snapshot-parquet>
```

Le Silver `7fc3e5bb9ebfb4f29bb40404175dc332ff24820f8e1af1017b09120f0186c2b2` contient 1 668 observations ; sa comparaison complète avec la référence `9a3229dee889cbedcc7a6c308b71480c12097bfc456cf19d018f2f51204a4489` a réussi. Gold a produit et comparé 874 heures, 40 jours et 8 semaines. Lors du premier essai, 228 timestamps d'ingestion différaient car le staging JSON précédent ramenait la précision aux millisecondes. Le parcours corrigé utilise la valeur du staging confirmé ; le brut garde la précision initiale. Le premier résultat Silver reste séparé et ne doit pas être pris pour la version concordante.

Il s’agit d’une capture bornée qui charge les objets dans la mémoire du driver. L’énumération et la lecture ne forment pas un instantané atomique face aux écrivains des anciens pipelines : ne pas publier les sources simultanément. Les commandes Delta participantes utilisent un verrou consultatif PostgreSQL partagé entre l’hôte et Airflow ; ce verrou ne protège pas contre les écrivains qui l’ignorent ni contre une perte de session sans fencing. Les tables Silver, quarantaine et Gold ne forment pas une transaction commune : seuls les ensembles accompagnés de leur manifest final doivent être utilisés. Une table Delta déjà confirmée est relue et comparée avant réutilisation ; des objets incomplets sans table Delta sont refusés pour inspection. Un test a interrompu un processus après confirmation d’une table synthétique, puis vérifié sa reprise sans réécriture : il ne couvre pas toutes les pannes. La conservation des en-têtes et timestamps Kafka n’est pas complète.

Le dashboard lit PostgreSQL, qui peut maintenant être alimenté depuis le Silver Delta vérifié par la commande `make delta-warehouse SILVER_RUN=<id-silver> GOLD_PREFIX=<prefix-gold>`. Le chargement vérifie les manifests, compare les agrégats Gold au Silver, puis vérifie les faits dans la transaction avant validation. Une divergence provoque un rollback ; aucune donnée existante n’est supprimée. Un DAG manuel enchaîne également un backtest MLflow ; voir `docs/ml.md`. Un premier dashboard Grafana limité à l'entrepôt et un catalogue manuel sont disponibles ; voir `docs/grafana.md` et `docs/catalogue.md`. Il reste à compléter la supervision et la gouvernance, automatiser la collecte et démontrer la chaîne complète.

## DAG Airflow manuel et validation locale

`energy_delta_manual` enchaîne Bronze Delta, construction du Silver Parquet de référence, Silver Delta avec GX, comparaison et Gold Delta, chargement PostgreSQL transactionnel, puis contrôle des indicateurs. Il ne lance pas NiFi, n'entraîne pas de modèle et n'est pas planifié automatiquement. Les DAGs restent en pause par défaut. Airflow utilise un environnement Python Delta distinct ; le premier lancement peut télécharger les dépendances Maven dans son volume de travail.

```sh
make up-orchestration
docker compose --profile core --profile orchestration exec -T airflow airflow dags test energy_delta_manual 2026-12-20T02:00:00+00:00
make test-delta-lock
make test-delta-airflow-lock
make test-delta-recovery
```

Ces commandes nécessitent les services locaux. Les tests de verrou vérifient deux sessions PostgreSQL ainsi que la contention entre l'hôte et le conteneur. Le test de reprise crée un bucket temporaire synthétique, arrête le groupe de processus de test après confirmation d'une table et vérifie sa réutilisation. Il ne prouve ni la reprise au milieu d'une écriture ni la fiabilité de chaque scénario de panne.

Le 20 décembre, deux exécutions ponctuelles du DAG ont validé Bronze → Gold, la seconde en réutilisant les tables. Une troisième a également chargé 1 668 faits dans PostgreSQL ; une relance du chargement a conservé 1 668 clés distinctes. Le dashboard a été testé avec l'API locale. `airflow dags test` ne prouve pas une exécution périodique par le scheduler ni une installation vierge complète.
