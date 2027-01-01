# Ingestion Elexon avec Apache NiFi

Ce pilote utilise NiFi 1.28.1, l'image officielle Linux ARM64 épinglée par digest, et le Kafka local. Le flux est :

```text
Planification NiFi (120 s)
  → InvokeHTTP Elexon ATL (dates UTC, avec recouvrement)
  → PublishKafka (réponse JSON complète)
  → topic energy.elexon.responses.v1
  → pont Python (validation et adaptation de chaque observation)
  → topic energy.demand.raw.v1
  → Spark Structured Streaming → Bronze et staging Silver existants
```

Les observations proviennent de l'API REST publique Elexon ; ce mode est du polling et ne constitue pas une connexion IRIS ni une garantie de temps réel. Le topic de réponses est séparé du topic de messages normalisés. Le pont lit les transactions Kafka confirmées et archive les octets exacts de chaque réponse dans le bucket Bronze avant de vérifier sa structure et l'identité du dataset. Les réponses malformées vont dans la DLQ avec leur contenu encodé en base64. L'offset d'entrée n'est confirmé qu'après l'archivage et les confirmations Kafka de toutes les sorties. Une panne peut entraîner des doublons : il ne s'agit pas d'exactly-once. Les timestamps peuvent être absents ou invalides dans les observations et la validation détaillée reste assurée par Spark. Le nom d'objet utilise `NIFI_RESPONSE_EPOCH`, le topic, la partition et l'offset ; ne pas réinitialiser le topic ou ses offsets sous la même époque, au risque de conflits d'identité. Ce stockage ne conserve pas encore l'ensemble des en-têtes ni le timestamp Kafka.

## Démarrage local

```sh
make up-nifi
# Attendre que https://127.0.0.1:18443/nifi s'ouvre.
PYTHONPATH=src .venv/bin/python -c 'from energy.ingestion.nifi_bridge import ensure_response_topic; ensure_response_topic("127.0.0.1:19092")'
.venv/bin/python scripts/configure_nifi.py
.venv/bin/python scripts/manage_nifi_pilot.py status
```

La configuration crée le groupe `energy-elexon-pilot-v1` à l'état arrêté, et refuse de remplacer un groupe déjà présent. Si la création échoue en partie, inspecter le groupe dans NiFi : le script ne le supprime pas automatiquement. NiFi utilise un certificat local auto-signé ; les scripts désactivent sa vérification exclusivement pour `localhost` ou `127.0.0.1`. Les identifiants par défaut dans `.env.example` sont réservés au développement. Pour des valeurs personnalisées, définir les mêmes variables dans `.env` pour Docker et les exporter dans le shell pour les scripts ; les données des volumes NiFi persistent et la rotation des identifiants n'est pas automatique. Adapter `NIFI_API_URL` si le port est modifié.

Pour un parcours continu, démarrer le pont et Spark dans des terminaux distincts, puis démarrer le groupe NiFi :

```sh
make nifi-bridge
make structured
.venv/bin/python scripts/manage_nifi_pilot.py start
```

Pour arrêter les requêtes Elexon, exécuter `.venv/bin/python scripts/manage_nifi_pilot.py stop`, puis arrêter les deux processus avec `Ctrl-C`. NiFi conserve les files dans ses volumes. Les erreurs HTTP sont redirigées dans la file de reprise, y compris les erreurs non transitoires : surveiller les bulletins et files NiFi, car un problème durable demande une intervention. Le pont seul ne lance ni Spark, ni la réconciliation, ni le chargement de PostgreSQL. La chaîne en continu et la reprise après panne restent à valider entièrement.

## Test local du 20 décembre 2026

NiFi a publié une réponse Elexon réelle de 71 observations. Le pont l'a convertie ; une lecture indépendante de Kafka a comparé les 71 identifiants temporels et empreintes des messages source et destination. Spark a ensuite traité un lot de 153 messages comprenant ces 71 observations. Les 71 étaient présentes parmi les observations valides réelles du manifeste de lot. Après réconciliation batch/stream, le snapshot Silver `9bb1aa854818d73dff0b525e6d0072fed6f5b867969bf35f493fb8d77d7b338e` a été relu : 1 667 clés, aucun doublon détecté. Le Gold correspondant et les 40 journées de la vue PostgreSQL ont concordé ; PostgreSQL a été actualisé. Ce snapshot utilise le chemin Parquet existant, sans contrôles GX activés, et non les pilotes Delta. Le flux NiFi a été arrêté après ce test : aucune actualisation continue n'est revendiquée.
