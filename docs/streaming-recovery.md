# Test borné de reprise streaming

Le scénario vérifie le parcours réel NiFi → Kafka → pont Python → Spark Structured Streaming → MinIO, puis la livraison Delta/GX/Gold/PostgreSQL. Il conserve les groupes Kafka, le topic, l'époque et les checkpoints existants. Il ne crée aucune observation synthétique.

## Procédure

1. Vérifier que le groupe NiFi est valide et arrêté et qu'aucun autre pont ou job Structured Streaming local n'est actif. Capturer les offsets et l'état de l'entrepôt.
2. Démarrer `make structured` avec Java 17 et `make nifi-bridge`, puis `.venv/bin/python scripts/manage_nifi_pilot.py start`.
3. Attendre une réponse Elexon réelle, sa publication par le pont, son marqueur MinIO et son commit dans `data/checkpoints/structured-v1/commits/`.
4. Arrêter uniquement le pont lancé pour le test. Laisser NiFi collecter la réponse suivante. Capturer une fin de journal Kafka qui avance alors que l'offset confirmé du pont reste fixe. Les offsets incluent aussi des enregistrements transactionnels ; leur différence n'est pas un nombre d'observations manquantes.
5. Arrêter le groupe NiFi, puis relancer `PYTHONPATH=src .venv/bin/python -m energy.ingestion.nifi_bridge --once` sur le groupe existant. Attendre le nouveau commit Spark.
6. Comparer les identités temporelles et les empreintes de chaque réponse NiFi archivée avec les objets Silver de staging du lot Spark correspondant. Vérifier aussi les empreintes des objets référencés dans le marqueur.
7. Arrêter Spark après le commit, puis exécuter `make structured ONCE=1` sur le même checkpoint. Vérifier qu'aucun lot confirmé n'est retraité et que l'identité de la requête reste conservée.
8. Exécuter `make delta-watch ONCE=1`, lire son résultat qualité et chargement, puis répéter cette commande sans nouvelles entrées pour contrôler le retour `unchanged`. Un écrivain Airflow concurrent peut légitimement déclencher une nouvelle livraison : comparer les identifiants plutôt que supposer une invariance.
9. Vérifier les clés uniques PostgreSQL, les observations attendues et l'API. Conserver les journaux ; laisser le groupe NiFi arrêté et terminer les processus locaux du test sans effacer les checkpoints ni les volumes.

Sur macOS, définir `JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home` si c'est le JDK 17 installé. Le script de démarrage Spark peut afficher le fuseau local dans ses journaux ; les dates métier sont traitées en UTC. Ne pas réutiliser aveuglément les PID d'un essai précédent pour arrêter un processus.

## Portée

Il s'agit d'une panne du pont entre deux réponses et d'un arrêt Spark après confirmation d'un lot. Le scénario ne prouve pas une reprise après panne au milieu de toutes les écritures, une haute disponibilité ou une garantie exactly-once globale. Des réponses répétées peuvent produire plusieurs messages Kafka pour les mêmes observations métier ; la déduplication de l'entrepôt doit être vérifiée séparément. IRIS n'intervient pas : NiFi interroge l'API REST Elexon.

Les preuves de l'essai du 31 décembre sont conservées dans `data/streaming-recovery-2026-12-31/`. Le bilan final est enregistré dans `REPORT.md` après la livraison et les contrôles.
