# Installation isolée avec Docker

Le scénario `scripts/clean_install.py` teste un environnement neuf sur l'hôte existant : nouveaux conteneurs, réseau, volumes PostgreSQL, MinIO, Kafka et volume de travail. Il utilise le conteneur `pipeline` pour la collecte, Spark, Delta, Great Expectations et les migrations. Aucun environnement Python du projet ni checkpoint de l'hôte n'est monté dans ce conteneur.

Le test requiert Docker Desktop avec Compose, Python standard sur l'hôte et un accès réseau aux registres, aux dépôts de paquets, à Maven et à Elexon. Il ne constitue pas un test sur un second ordinateur ou après réinstallation du système.

## Exécution

Depuis la racine du dépôt :

```sh
python3 scripts/clean_install.py
```

Un nouveau nom `energy-clean-...` est généré. Le script refuse tout projet possédant déjà des conteneurs, volumes ou réseaux sous ce nom. Les ports par défaut sont ceux du projet courant augmentés de 10 000 ; ils sont vérifiés avant le démarrage. Pour choisir un autre espace :

```sh
python3 scripts/clean_install.py --project energy-clean-mon-essai --port-offset 12000
```

Les identifiants de développement viennent de `.env.example`. Ils restent destinés à une utilisation locale. Les interfaces sont liées à `127.0.0.1`. Les fichiers et journaux du test sont enregistrés dans `data/clean-installs/<projet>/`, hors Git. Le script ne copie pas les données précédemment collectées.

Si le DNS fourni par Docker Desktop ne résout pas Elexon, diagnostiquer ce point depuis le conteneur. L'option `--dns-server <adresse-IP>` permet de choisir explicitement un résolveur pour le seul conteneur de traitement du test. Elle génère un fichier Compose supplémentaire, sans changer la configuration réseau de l'hôte ni celle des services existants. La vérification TLS reste active.

## Vérifications du scénario

Le test construit les images de traitement et d'interface depuis les Dockerfiles et leurs dépendances figées. Les images de base et les couches de build peuvent être mises en cache par Docker. Le stockage est contrôlé avant initialisation : aucune table applicative et aucun bucket MinIO ne doivent être présents.

L'initialisation applique les migrations SQL, crée les rôles de lecture et de supervision et prépare les buckets. Une seconde exécution doit réutiliser cette initialisation. L'API est ensuite contrôlée avec une base vide : elle ne doit exposer aucune observation.

Une collecte batch historique et une interrogation Elexon réelle alimentent le stockage brut et Kafka. Spark confirme les messages disponibles sur un checkpoint neuf. Le worker livre ensuite Bronze, Silver avec les contrôles Great Expectations et Gold Delta dans PostgreSQL. Une nouvelle invocation du worker sans nouvelle entrée doit retourner `unchanged`.

Le scénario compare le nombre de faits et de clés distinctes, contrôle la dernière observation de l'API et exécute les sept onglets Streamlit avec son API de test. Enfin, il arrête puis redémarre les services et vérifie que la dernière observation est conservée.

Les composants testés dans ce scénario sont PostgreSQL, MinIO, Kafka, le runtime de traitement, l'API, Streamlit, Grafana et le collecteur de sondes. Le flux est produit par le client polling Python ; la configuration NiFi, le scheduler Airflow et MLflow disposent de validations distinctes et ne sont pas inclus dans ce scénario.

## Conservation des résultats

Les services du projet isolé sont arrêtés en fin de test, y compris en cas d'échec après le démarrage. Les volumes et preuves restent conservés. Aucune commande `down -v` n'est exécutée. Le fichier `results.json` contient les résultats structurés ; la présence d'une étape finale `complete` avec statut `verified` indique le succès du scénario entier. Un fichier partiel ne prouve pas une installation réussie.

Les anciens services ne sont ni arrêtés ni réinitialisés par ce scénario. Les noms d'images du runtime et du dashboard sont également propres au projet de test.

## Résultat du 27 décembre 2026

Le projet `energy-clean-20261227-verify3`, lancé avec `--dns-server 1.1.1.1`, a terminé toutes les étapes. Le runtime construit était `linux/arm64`. Le stockage initial comportait zéro table applicative et zéro bucket ; quatre migrations et cinq buckets ont été initialisés, puis réutilisés sans recréation.

La réponse batch réelle de 97 lignes et les 76 messages de polling ont produit 173 observations Silver Delta, sans quarantaine, avec neuf contrôles GX réussis. Les trois tables Gold comparées comportaient 100 heures, 6 jours et 2 semaines. Le chargeur a vérifié les 173 faits avant commit. La lecture SQL a confirmé 173 clés distinctes et la relance du worker a retourné `unchanged`.

L'API et les sept onglets Streamlit ont été contrôlés. L'arrêt et le redémarrage des services ont conservé la dernière observation, puis les services isolés ont été arrêtés sans effacement des volumes. Les résultats et journaux se trouvent dans `data/clean-installs/energy-clean-20261227-verify3/`.

Les essais précédents `energy-clean-20261227-verify` et `energy-clean-20261227-verify2` ont mis en évidence, respectivement, les droits initiaux du volume Kafka et une résolution DNS défaillante vers Elexon. Le service `kafka-storage-init` prépare maintenant les droits du volume Kafka avant le lancement du broker. Le choix du résolveur reste une option explicite propre à l'environnement.

## Extension NiFi, Airflow et MLflow

Après un scénario de base réussi, le script suivant étend **ce même projet isolé**. Il exige que les volumes NiFi, Airflow et MLflow n'existent pas encore et conserve cette preuve dans un journal distinct :

```sh
python3 scripts/verify_optional_services.py --project energy-clean-mon-essai
```

Le script construit les images Airflow et MLflow, configure le groupe NiFi arrêté, puis collecte une réponse Elexon réelle avec le pont Kafka. Spark traite les messages disponibles. Une collecte historique de janvier fournit les données nécessaires au backtest. Le DAG `energy_full_manual` est déclenché et exécuté par le scheduler Airflow : Bronze, référence Parquet, Silver et qualité, Gold, PostgreSQL, contrôle de l'entrepôt et backtest MLflow. Le nom du DAG désigne un déclenchement manuel ; ses tâches sont exécutées par le scheduler, sans `airflow dags test`.

Le contrôle MLflow télécharge le modèle et recalcule ses métriques sur les mêmes observations. L'arrêt puis le redémarrage des trois services doivent conserver la définition NiFi, l'historique du DAG, le run MLflow et le modèle téléchargeable. Le groupe NiFi doit rester arrêté et le DAG est remis en pause. Les services isolés sont arrêtés à la fin ; les volumes restent conservés.

Les résultats sont écrits dans `data/clean-installs/<projet>/optional-services/results.json`. Seule une étape `complete` avec statut `verified` établit la réussite de l'extension. Pour reprendre un essai interrompu, `--resume` réutilise exclusivement l'état enregistré par ce script et conserve les journaux des tentatives. Cette reprise ne constitue pas un nouveau test sur volumes vierges.

L'option `--dns-server 1.1.1.1` applique un résolveur explicite aux conteneurs de traitement, NiFi, Airflow et MLflow du test. Si le registre GHCR est indisponible, `--use-cached-mlflow` permet de vérifier la version 2.22.1 d'une image locale existante et de la référencer sous un nom propre au projet. L'identité et la plateforme de cette image sont enregistrées. Cette option teste le démarrage sur stockage neuf, mais **ne valide pas la reconstruction de l'image MLflow depuis le registre**.

NiFi expose son API après l'initialisation de ses extensions Java. Son contrôle de santé attend désormais une réponse HTTP de `/nifi-api/access/config`, plutôt que le seul démarrage du processus. La connexion est limitée à la boucle locale ; le certificat de développement auto-signé est accepté pour cette sonde et les outils d'administration locaux. La vérification TLS de la collecte Elexon reste active.

Airflow conserve sa base SQLite dans son volume de développement. Ses fichiers PID webserver peuvent également y survivre et leur numéro être réattribué au serveur de journaux après redémarrage : le serveur web croit alors qu'une instance existe déjà. Le lanceur `scripts/start_airflow.py` retire uniquement les deux fichiers PID webserver périmés avant de démarrer `airflow standalone`. Il refuse cette opération si le PID désigne encore un serveur web Airflow, ainsi qu'en cas de contenu invalide. Les tests vérifient aussi la conservation de la base. Cette correction ne transforme pas SQLite / SequentialExecutor en configuration de production.

### Résultat de l'extension du 27–28 décembre 2026

Le projet `energy-clean-20261227-verify3` a terminé l'extension avec `complete: verified`. Les volumes optionnels étaient absents avant le premier démarrage. Les échecs et reprises ont été conservés ; le dernier cycle effectif d'arrêt/redémarrage a réussi après correction des PID Airflow.

NiFi a publié une réponse réelle de 76 messages et Spark les a traités. Le DAG `energy_full_manual`, run `clean-install-20261227T161848`, a réussi ses sept tâches via le scheduler. Le run MLflow `87a647ec02644d9685429af4029104fb` a utilisé 1 439 observations historiques de janvier. Le modèle téléchargé a reproduit une MAE finale de 2 016,42 MW sur 289 exemples. La baseline reste meilleure en validation globale et le modèle n'est pas promu.

Les contrôles de reprise ont retrouvé la même définition NiFi, l'historique des sept tâches Airflow, le même run MLflow et le modèle rechargé avec les mêmes métriques. Les services isolés sont arrêtés, les volumes et journaux conservés. Les 88 tests unitaires ont réussi après les corrections.

L'essai a utilisé `--dns-server 1.1.1.1 --resume --use-cached-mlflow`. Le premier lancement n'utilisait pas `--resume`. L'image MLflow locale vérifiée est ARM64, version 2.22.1, identifiée par `sha256:40411e163293523f0e2e251f47af0c47752e2d4e550fe870910e2e0be93126ec`. Le blocage GHCR et le recours au cache sont consignés ; ce résultat ne prouve pas une reconstruction sans cache de cette image.
