# Guide de reproduction — phases 0 et 1

Sur macOS ARM64 : installer Docker Desktop, Python 3.11 et Java 17 ; démarrer Docker Desktop. Les tests locaux ont utilisé Python 3.11.15, Java 17.0.17, Spark 3.5.7, Scala 2.12.18 et Hadoop 3.3.4. MinIO et Kafka ont été démarrés sur Linux ARM64 ; Spark fonctionne sur l'hôte en `local[2]`. Le pipeline batch utilise le SDK MinIO pour transférer les fichiers depuis et vers le driver, sans S3A. Le connecteur Spark Kafka a été testé pour le streaming ; S3A reste à vérifier avant utilisation.

```sh
make setup
make test
make test-spark
make up
make backfill START=2025-01-01 END=2025-01-31
make backfill START=2025-01-01 END=2025-01-31
make bronze
make silver
```

La dernière commande affiche un `snapshot_id`. Vérifier les fichiers publiés et leur schéma avec `make verify-silver SNAPSHOT=<snapshot_id>`. Une deuxième exécution de `make silver` doit afficher `existing` après contrôle des checksums. Le script lit tous les manifests Bronze batch, pas les événements replay ou polling du streaming. Le verrou est local au système de fichiers du processus : le volume de travail Airflow étant distinct du répertoire `data` de l'hôte, il ne coordonne pas les deux. **Ne pas lancer simultanément des publications Silver ou Gold depuis Airflow et depuis l'hôte**, ni depuis plusieurs machines ou copies du dépôt. Les snapshots incomplets sans manifest sont ignorés. Les objets et volumes ne sont pas effacés automatiquement ; `make down` arrête les services sans supprimer leurs volumes.

Pour actualiser manuellement les corrections récentes : `make refresh OVERLAP_HOURS=48`, puis `make bronze` et `make silver`. La fenêtre REST est élargie aux dates UTC entières : elle peut donc couvrir plus d'heures que demandé. Les heures sont comprises entre 1 et 120. La tâche est manuelle ici ; une planification Airflow fait partie de la phase 3.

Les identifiants par défaut sont strictement locaux. `.env.example` contient des exemples ; ne pas enregistrer `.env` ou des secrets dans Git. Compose lit `.env`, tandis que les processus Python requièrent l'export des variables dans le shell. Le registre officiel MinIO n'ayant pas été accessible lors des essais, l'image utilise un miroir tiers épinglé par digest ; sa provenance n'a pas été vérifiée indépendamment. Le fichier de dépendances transitives est figé pour l'environnement testé, sans hashes de paquets. La disponibilité des versions sur d'autres plateformes n'est pas garantie.

En cas d'échec REST, les erreurs sont enregistrées dans `data/staging/failures` sans message d'exception et le checkpoint n'avance pas. Les réponses vides sont conservées, sans prouver une couverture complète. Vérifier les droits avant toute redistribution de données Elexon. Les petits fichiers Parquet créés par les partitions journalières nécessiteront une stratégie de compaction à mesure que le volume augmente. Ne pas effacer le volume Kafka : voir l'incident et les limites dans `STATUS.md`.

## Réconciliation streaming

Après traitement de nouveaux messages par `make structured`, lancer `make reconcile`. Le script ne prend que les manifests de micro-lots terminés et vérifie les checksums des objets réels avant consolidation ; les objets replay et ceux d'un lot incomplet ne sont pas intégrés. Lire le snapshot produit par son identifiant, puis utiliser `make verify-silver SNAPSHOT=<snapshot_id>`. Le checkpoint Spark et les objets publiés sont durables localement, pas répliqués ; ne pas lancer plusieurs copies concurrentes.

Pour une surveillance continue, lancer `make reconcile-watch INTERVAL=60` dans un processus séparé. Il calcule une empreinte des manifests batch et des lots streaming réels, puis ne lance le snapshot que si cette empreinte change. Les lots uniquement replay sont ignorés pour le déclenchement. Le chemin `data/checkpoints/reconcile-worker/state.json` contient le dernier `snapshot_id` réussi ; l'état n'avance pas si la consolidation échoue. Le processus réessaie lors du prochain intervalle et doit rester démarré : il n'y a pas encore de service Docker ou DAG Airflow pour le lancer automatiquement. Sur un arrêt ou une suppression d'objet, vérifier les logs et exécuter `make verify-silver` ; le contrôle rapide d'une entrée inchangée vérifie la présence du manifest, pas tous les fichiers Parquet.

Pour tester une interruption du broker local pendant une requête Spark active, exécuter explicitement `make test-kafka-recovery` avec les services locaux déjà démarrés et au moins une réponse Elexon dans `data/staging/raw`. Le test suspend le conteneur Kafka pendant 12 secondes et le rétablit dans un bloc de nettoyage ; il publie deux observations historiques marquées replay, avec un checkpoint et une époque temporaires. Ne pas utiliser ce test contre un broker partagé. Le test est ignoré par défaut et n'affecte pas les KPI réels. Il vérifie les deux messages et l'absence de nouveaux objets de staging après redémarrage du checkpoint, mais ne prouve pas une garantie exactly-once de bout en bout.

Les micro-lots traités avant l'ajout des manifests ne sont pas automatiquement éligibles. S'ils sont encore dans Kafka, les retraiter avec **une nouvelle époque et un nouveau checkpoint**, puis réconcilier. Le test local a utilisé `recon-v1` et `data/checkpoints/structured-reconcile-v1` ; ne pas réutiliser une époque avec un checkpoint réinitialisé. Si la rétention Kafka a déjà supprimé les messages, reprendre depuis Bronze ou un backfill REST après vérification ; ne pas prétendre les avoir récupérés automatiquement.

## Vue à watermark

Lancer `make watermark MODE=real` et, si nécessaire, `make watermark MODE=replay` dans des processus séparés. `ONCE=1` traite les fichiers déjà disponibles ; `HOURS=24` règle le délai. La requête conserve les révisions distinctes et déduplique les versions identiques dans la fenêtre d'état. Une ligne trop tardive pour la vue à watermark reste dans MinIO et sera incluse dans une réconciliation batch. Les journaux Spark exposent `numRowsDroppedByWatermark` et `numDroppedDuplicateRows`.

Les fichiers d'entrée sont publiés après le manifest du micro-lot et copiés dans MinIO. `make watermark-restore` les récupère avec validation des checksums ; `legacy_markers` compte les anciens lots qui ne disposent pas de cette copie. Ces anciens lots ne sont pas restaurés automatiquement et doivent être retraités depuis Kafka si sa rétention le permet. Les répertoires `data/structured-watermark/<mode>/checkpoint` et `parquet` forment une paire à conserver ou restaurer ensemble. Changer la durée du watermark ou réinitialiser l'état nécessite un nouveau répertoire de sortie et un nouveau checkpoint ; ne pas réutiliser une sortie Parquet avec un état réinitialisé.

## Gold et entrepôt PostgreSQL

```sh
make up
make migrate
make test-postgres
make gold SNAPSHOT=<snapshot_id>
make warehouse-load SNAPSHOT=<snapshot_id>
make verify-gold-warehouse GOLD=<gold_id>
```

Le `snapshot_id` provient de `make silver`, `make reconcile` ou de l'état du service de réconciliation. Le calcul Gold et le chargement vérifient les checksums Silver et refusent les données simulées. Les agrégats ne remplissent pas les périodes manquantes ; l'énergie est estimée par `MW × 0,5 h` pour chaque intervalle présent. Les données hebdomadaires exposent une couverture sur les jours observés **et** sur la semaine complète. `verify-gold-warehouse` compare les indicateurs journaliers Gold aux vues SQL ; il suppose que PostgreSQL correspond au snapshot Gold choisi.

Les migrations sont appliquées dans l'ordre sous verrou PostgreSQL, une seule fois selon `schema_migrations`. Le suivi ne contient pas encore de checksum de fichier ; ne pas modifier une migration déjà appliquée, ajouter une nouvelle version. Le chargeur utilise un upsert transactionnel ; une révision obsolète ne remplace pas une publication plus récente et les erreurs de chargement sont enregistrées par type, sans message sensible. Le nombre `input_rows` indique les lignes présentées, pas le nombre de lignes modifiées.

## Orchestration Airflow locale

`make up-orchestration` construit le profil ARM64 et applique les migrations. Ouvrir `http://127.0.0.1:18080` ; l'utilisateur local est `admin` et son mot de passe généré est lisible localement avec `docker compose exec -T airflow cat /opt/airflow/standalone_admin_password.txt`. Ne pas partager ce mot de passe dans le chat ou Git. Les DAGs sont initialement en pause ; activer `energy_hourly_refresh` dans l'interface ou avec `docker compose exec -T airflow airflow dags unpause energy_hourly_refresh` seulement lorsque la collecte horaire est souhaitée. Le DAG `energy_manual_backfill` accepte la configuration JSON `{"start":"2025-01-01","end":"2025-01-02"}`.

Tests réels exécutés : `docker compose exec -T airflow airflow dags test energy_manual_backfill 2025-01-03T00:00:00+00:00 --conf '{"start":"2025-01-01","end":"2025-01-02"}'` et `docker compose exec -T airflow airflow dags test energy_hourly_refresh 2025-01-04T00:00:00+00:00`. Les sept tâches ont réussi dans chaque parcours. `dags test` exécute un parcours ponctuel ; il ne prouve pas qu'une exécution périodique a eu lieu via le scheduler. Le scheduler a été vérifié actif séparément. Le profil utilise SQLite et `SequentialExecutor`, un seul écrivain et des volumes persistants ; il est destiné au développement local. Les dépendances directes de l'image sont épinglées, mais leurs dépendances transitives ne sont pas entièrement verrouillées. Le streaming permanent n'est pas exécuté par Airflow.

## Accès IRIS futur

Le [guide officiel Elexon](https://github.com/elexon-data/iris-clients) décrit la création d'un compte, d'une file et d'un secret client. Les champs IRIS dans `.env.example` sont des emplacements réservés : **l'adaptateur IRIS n'est pas encore implémenté** et aucune connexion n'a été validée. Quand il sera prêt, conserver les valeurs personnelles uniquement dans une configuration locale ignorée par Git ou un gestionnaire de secrets ; ne pas les communiquer dans le chat. Il faudra vérifier directement si ATL est disponible et examiner un vrai message avant de le normaliser. En attendant, utiliser le polling REST ou le replay clairement identifié.
