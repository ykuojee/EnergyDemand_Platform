# Automatisation, évaluation prospective et alertes

## Chaîne planifiée

Le DAG Airflow `energy_forecast_halfhourly` utilise le scheduler existant, toutes les 30 minutes UTC, avec une seule exécution active et sans rattrapage de tout l'historique (`catchup=False`). Il est initialement en pause sur une installation neuve. Le run MLflow utilisé doit être choisi explicitement dans `ENERGY_FORECAST_RUN_ID` ; aucun modèle n'est sélectionné ou promu automatiquement.

Les sept tâches sont : début du cycle → collecte REST Elexon → publication Bronze → livraison Delta/GX/Gold/PostgreSQL → évaluation des prévisions antérieures → nouvelle inférence expérimentale → fin du cycle. La collecte relit les neuf derniers jours et la journée courante, pour couvrir les décalages hebdomadaires et les mesures à évaluer. Elle conserve les réponses réelles et leurs révisions. Le worker vérifie les snapshots et utilise le verrou PostgreSQL partagé avec les autres écrivains Delta.

La tâche de prévision autorise explicitement une couverture partielle, visible dans la restitution. Elle emploie une clé `request_id` dérivée du run Airflow. Si une publication est déjà enregistrée pour cette demande, une reprise la réutilise au lieu de créer une deuxième origine. Une contrainte UNIQUE empêche également deux commits pour une même demande. Il ne s'agit pas d'une garantie exactly-once entre tous les systèmes.

Le cycle est enregistré dans `pipeline_runs` sous `forecast_cycle` ; les journaux détaillés des sous-processus sont conservés dans le volume Airflow, sous `/opt/energy/data/forecast-cycle-logs/`. Les sorties ne contiennent pas de secrets. Les commandes sont lancées sans shell, avec timeout ; une annulation Airflow termine le groupe de processus du traitement, y compris Spark. La limite du DAG est de 25 minutes. Les tâches échouées sont réessayées une fois, puis le cycle est marqué en échec.

Cette planification requiert Docker Desktop et les conteneurs démarrés. Elle ne s'exécute pas quand l'ordinateur dort ou que Docker est arrêté. Elle ne lance pas NiFi ni le streaming permanent ; cette chaîne décisionnelle périodique utilise la collecte REST batch réelle.

## Évaluation prospective

La table `forecast_evaluations` enregistre uniquement des prévisions effectivement publiées avant leur cible. Une mesure ne devient éligible qu'après sa cible, sa publication et son ingestion, toutes antérieures à l'heure d'évaluation. La mesure disponible dans l'entrepôt au premier passage éligible de l'évaluateur est figée avec sa date de publication, son ingestion et son hash. Ce n'est pas une reconstruction de la première publication Elexon de tous les événements.

Une révision ultérieure n'écrase pas ce premier score. Le modèle, sa prévision et les baselines utilisent les entrées sauvegardées au moment de l'émission, et non des observations recalculées aujourd'hui. La vue `vw_forecast_scores` expose MAE, RMSE, erreurs des baselines et nombres de cibles appariées. Les erreurs ne sont jamais affichées comme zéro quand aucune mesure n'est disponible.

L'API `/api/v1/forecasts/evaluation` et l'onglet Forecasting montrent la dernière origine ayant des scores, ou une attente si aucune n'est encore évaluable. L'origine évaluée peut différer de la nouvelle prévision, dont les cibles sont encore futures ; les dates sont affichées. Les agrégats portent uniquement sur les cibles appariées, pas sur une journée complète ni un benchmark généralisable. L'évaluation ne promeut aucun modèle.

## Alertes Grafana locales

Cinq règles provisionnées dans `infra/grafana/provisioning/alerting/energy.json` sont évaluées chaque minute, avec une minute d'attente avant déclenchement :

| Règle | Déclenchement |
| --- | --- |
| Observations anciennes | Dernière observation absente, future de plus de 30 minutes ou ancienne de plus de 90 minutes. |
| Service essentiel indisponible | API, MinIO, MLflow, Kafka TCP ou serveur web Airflow indisponible/inconnu ; sonde absente ou ancienne de plus de deux minutes. |
| Cycle échoué ou arrêté | Dernier cycle échoué, en cours depuis plus de 25 minutes, absent ou sans nouveau départ depuis 90 minutes. |
| Horizon expiré | Aucune cible publiée ne reste dans le futur. |
| Prévision incomplète | Couverture du dernier lot inférieure à 48 / 48. |

Une requête sans résultat ou en erreur devient une alerte plutôt qu'un état sain. Le scheduler Airflow est aussi sondé, mais son signal de heartbeat n'entre pas dans l'alerte de disponibilité : le profil local `SequentialExecutor` peut interrompre son heartbeat pendant un traitement long. La règle de durée/fraîcheur du cycle contrôle alors le fonctionnement de la chaîne. Kafka reste une sonde TCP, pas une preuve de livraison fonctionnelle.

Les alertes sont consultables dans [Grafana](http://127.0.0.1:13000/alerting/list), également accessible depuis Streamlit. Le dashboard `energy-forecast-ops` montre cycles, couverture et scores prospectifs. Aucun email, Slack ou autre destinataire externe n'a été configuré. Les règles sont générées par `scripts/generate_alert_rules.py` selon le [format de provisioning Grafana](https://grafana.com/docs/grafana/latest/alerting/set-up/provision-alerting-resources/file-provisioning/).

## Démarrer et contrôler

Dans `.env`, définir un run réel terminé dans `ENERGY_FORECAST_RUN_ID`. Sur l'hôte testé, MLflow Energy utilise le port 15001 ; le port 15000 est occupé par un autre service. `ENERGY_DNS_SERVER=1.1.1.1` configure le résolveur du seul conteneur Airflow, après constat d'un échec DNS avec le résolveur Docker par défaut. Le TLS Elexon reste vérifié ; adapter ce résolveur au réseau utilisé.

```sh
make migrate
make reader
docker compose --profile core --profile ml --profile orchestration --profile monitoring --profile dashboard up -d --wait postgres minio kafka mlflow airflow api dashboard grafana service-monitor
docker compose --profile core --profile orchestration exec -T airflow airflow dags unpause energy_forecast_halfhourly
```

Pour suspendre les nouvelles exécutions, mettre ce DAG en pause dans Airflow. Les tâches déjà en cours ne sont pas arrêtées par la pause. Contrôles :

```sh
.venv/bin/python scripts/verify_operational_alerts.py
PYTHONPATH=src .venv/bin/python -m energy.ml.evaluate
```

Le script `scripts/test_service_alert.py` provoque volontairement une interruption courte de l'API, attend l'alerte puis restaure l'API dans un bloc `finally` et vérifie le retour normal. Il exige l'accès Docker et doit être lancé explicitement ; il ne fait pas partie des tests hors réseau par défaut.

## Validation du 29 décembre 2026

Le run `scheduled__2026-12-29T10:00:00+00:00`, de type **scheduled**, a réussi ses sept tâches après une correction DNS et la reprise de la tâche interrompue pendant la recréation du conteneur. Il n'a pas été exécuté par `airflow dags test`. Le DAG reste actif pour les émissions suivantes. La première exécution a donc nécessité cette intervention ; une exploitation prolongée sans intervention reste à observer.

Le worker a chargé **17 999 observations** avec zéro quarantaine et neuf contrôles GX réussis ; chargement `ede4a215353b407fa1d618d4e8c91225`. La nouvelle origine du modèle `0923399adbe14dc596cd267a9345a6c3` est le 29 décembre à **10:46:48 UTC** : **20 prévisions sur 48**, sans compléter les trous. La répétition de la même `request_id` a retourné `unchanged` avec la même origine et 20 lignes.

Douze prévisions de l'origine du 28 décembre ont rencontré des mesures éligibles : MAE **882,99 MW**, RMSE **1 285,18 MW**, contre MAE 3 151,17 MW pour la baseline à −48 h et 4 605 MW pour la baseline hebdomadaire sur ces mêmes douze cibles. Ce premier échantillon est petit et incomplet ; il ne valide pas une performance durable et ne promeut pas le modèle.

Les cinq règles Grafana sont provisionnées et leurs requêtes sont évaluées sans erreur. Le test d'arrêt de l'API a observé `inactive → pending → firing → inactive` entre 10:44 et 10:47 UTC ; l'API a été restaurée. Les alertes de données anciennes et de couverture incomplète restent actives selon leurs seuils. En particulier, le seuil de fraîcheur de 90 minutes est conservateur face au délai de publication ATL proche de deux heures observé ici ; il signale un âge de mesure, pas nécessairement une panne de collecte.

Les **106 tests unitaires et 11 tests PostgreSQL** ont réussi. Les tests de base utilisent un schéma jetable et des fixtures identifiées comme synthétiques. AppTest a vérifié les sept onglets, `20 / 48` nouvelles prévisions et `12 / 22` scores sans exception. Les fichiers de preuve sont dans `data/operations-2026-12-29/` ; la capture Streamlit est `reports/assets/prospective-evaluation-2026-12-29.png`.
