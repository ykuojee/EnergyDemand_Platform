# Architecture et décisions

Le 31 décembre 2026, à la demande du propriétaire, React et TypeScript remplacent Streamlit comme interface principale. Nginx sert le client compilé et relaie `/api/v1` vers FastAPI sur la même origine. L'ancien Streamlit reste optionnel ; les parcours de données et les modèles sont conservés. Voir [l'interface React](react-dashboard.md).

```mermaid
flowchart LR
  REST[Elexon REST ATL] --> Batch[Ingestion batch]
  IRIS[IRIS si accès validé] --> Kafka[Kafka]
  REST --> Poll[Polling]
  Poll --> Kafka
  Kafka --> Stream[Spark Structured Streaming]
  Batch --> Bronze[MinIO Bronze]
  Stream --> Bronze
  Bronze --> Spark[Spark : Silver / Gold]
  Spark --> DB[PostgreSQL]
  Spark --> ML[Entraînement / MLflow]
  ML --> DB
  DB --> API[FastAPI]
  API --> UI[React / TypeScript via Nginx]
```

Ce diagramme est la cible, pas une affirmation d'implémentation. Airflow orchestre les tâches finies ; le streaming reste un processus indépendant. Un seul éditeur Silver ou une consolidation orchestrée évite les écritures Parquet concurrentes. Les données replay sont isolées des KPI réels. Les fenêtres REST peuvent se chevaucher : le brut est conservé et Silver sélectionne la publication la plus récente, puis le hash en cas d'égalité. Le staging local précède la publication dans MinIO Bronze. Spark lit les manifests et objets Bronze via le SDK MinIO, calcule localement les DataFrames et publie des images Parquet immuables via le SDK ; il n'utilise pas encore S3A. La publication finale est le manifest écrit après les fichiers. Les verrous locaux ne coordonnent pas les systèmes de fichiers distincts de l'hôte et du volume Airflow ; une seule publication Silver ou Gold doit être lancée à la fois, y compris entre ces deux environnements. Les fichiers orphelins après panne restent sans manifest et nécessiteront une procédure de nettoyage future.

Décisions : Python 3.11, Java 17, Spark 3.5.7 local et Kafka 3.9.1 en mode KRaft. Spark est compatible en principe avec Java 17 et ARM64 selon la [documentation Spark](https://spark.apache.org/docs/3.5.7/). Le sink Kafka expérimental stocke les messages bruts par topic/partition/offset et valide l'offset après stockage ; les messages invalides sont envoyés à une DLQ avant validation. Un crash peut provoquer une rediffusion, gérée à cette étape par la clé d'objet immuable, mais il ne prouve pas une sémantique exactly-once de bout en bout.

Le connecteur officiel `spark-sql-kafka-0-10_2.12:3.5.7` est testé avec le broker local. Structured Streaming utilise `foreachBatch` : chaque micro-lot conserve le brut dans MinIO, valide le contenu, puis écrit des objets de staging séparés réel/replay. Un manifest de lot immuable est écrit en dernier. La consolidation batch lit uniquement les manifests complets, contrôle les checksums et exclut le replay ; elle reprend la règle Silver de priorité des révisions pour dédupliquer les clés métier. Un processus de surveillance séparé vérifie périodiquement les manifests et relance la consolidation lorsque les entrées réelles changent ; les lots uniquement replay ne la déclenchent pas. Les coordonnées Kafka et une époque identifient les objets, et le checkpoint Spark local conserve les offsets. Le traitement est au moins une fois : une reprise peut répéter les envois DLQ. La consolidation batch ne filtre pas selon le watermark et traite aussi les anciennes corrections présentes dans un lot confirmé. S3A n'est pas utilisé.

Une seconde requête Structured Streaming lit les fichiers locaux des lots confirmés, qui sont aussi sauvegardés en Bronze MinIO. Elle applique un watermark d'événement configurable, 24 h par défaut, puis `dropDuplicatesWithinWatermark` sur dataset, instant et hash. Le hash préserve les révisions distinctes. Deux requêtes et deux checkpoints séparent réel et replay afin qu'une date de replay ne modifie jamais le watermark réel. Cette vue Parquet dérivée peut exclure les événements trop tardifs ; le batch de réconciliation lit les objets MinIO avant ce filtrage et peut donc reprendre ces corrections. La restauration des fichiers d'entrée ne restaure pas les checkpoints ni les sorties : ces derniers doivent être sauvegardés ensemble.

Gold calcule des agrégats horaires en UTC et journaliers/hebdomadaires selon Europe/London. L'énergie estimée additionne uniquement les observations valides multipliées par 0,5 heure. La couverture journalière utilise 46, 48 ou 50 périodes selon la date locale ; la couverture hebdomadaire complète inclut aussi les jours sans observations. Les moyennes hebdomadaires sont pondérées par le nombre d'observations, et le timestamp UTC distingue les heures locales répétées. Les jours totalement absents ne créent pas de lignes journalières fictives.

PostgreSQL utilise des dimensions de date et heure locales et une clé métier UTC. Le chargement paramétré est transactionnel et ne remplace une observation que si sa publication est plus récente ou, à publication égale, si son hash gagne le départage déterministe. Les données simulées sont refusées. Airflow local utilise deux DAGs batch à tâches finies, un manuel et un horaire ; ses métadonnées SQLite et son exécuteur séquentiel sont adaptés à une démonstration locale, pas à une exploitation distribuée.
