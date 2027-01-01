# Publication de prévisions expérimentales

Depuis le 31 décembre, la restitution principale utilise [React Gridline](react-dashboard.md), dans la rubrique Forecasting. Le parcours API et les données publiées restent les mêmes. Les mentions et captures Streamlit ci-dessous documentent les vérifications historiques ; l'ancien client reste disponible en option.

Depuis le 29 décembre, ce parcours est aussi lancé par un DAG toutes les 30 minutes, avec évaluation prospective et alertes. Voir le [guide d'automatisation](forecast-automation.md). Le scénario ci-dessous conserve les résultats de la première publication ponctuelle du 28 décembre.

Le parcours `energy.ml.predict` relie un modèle Spark MLlib terminé dans MLflow à PostgreSQL, à l'API en lecture seule et à l'onglet Streamlit **Forecasting**. Une publication expérimentale n'est pas une promotion opérationnelle du modèle.

## Calcul et disponibilité

Le modèle est choisi explicitement par son run MLflow. Le programme vérifie son état, son contrat de caractéristiques et les dates de fin d'entraînement et d'évaluation, qui doivent précéder l'émission. Il télécharge le modèle Spark et contrôle les colonnes de son assembleur.

L'horizon comprend les 48 prochains créneaux UTC de demi-heure : le premier commence à la prochaine demi-heure, le dernier au plus tard 24 heures après l'émission. `horizon_steps` est l'indice dans cette grille, pas un délai exact depuis une émission située entre deux demi-heures. Le modèle a initialement été évalué à 24 heures d'avance ; son utilisation sur toute cette grille reste expérimentale.

L'entraînement et l'inférence partagent la même fonction de caractéristiques. L'inférence crée uniquement des timestamps cibles, sans consommations futures ni labels fictifs. Les observations à −48 h et −168 h sont jointes par timestamp exact ; leurs publications doivent précéder cible −24 h. Cette condition est plus conservatrice que l'heure d'émission pour les premières cibles.

Par défaut, une grille incomplète est refusée. L'option explicite `--allow-partial` autorise les seuls créneaux disposant de toutes leurs caractéristiques. Aucune valeur n'est imputée. Le graphique est réindexé sur les 48 timestamps uniquement pour afficher les trous, avec `connectgaps=False`. La moyenne et le pic portent uniquement sur les estimations disponibles.

### Comprendre la couverture partielle

La route en lecture seule `GET /api/v1/forecasts/input-coverage` utilise le profil du dernier modèle publié pour diagnostiquer les 48 prochaines cibles à l'heure du contrôle. Dans Streamlit, ouvrir **Forecasting → Why are forecast slots missing?** : le tableau donne la cible, l'observation historique exacte requise, le décalage et la raison de son exclusion. Une cible peut manquer de plusieurs entrées ; les nombres de raisons ne doivent pas être additionnés comme des nombres de cibles distinctes.

Ce diagnostic utilise l'entrepôt actuel. Il ne prouve pas l'état de l'entrepôt à l'émission d'une ancienne prévision et ne génère aucune estimation. Le modèle expérimental conserve ses mêmes caractéristiques et seuils de disponibilité. Les relectures des 24, 25, 29 et 30 décembre effectuées le 31 n'ont apporté aucun timestamp supplémentaire. Il faut conserver les trous lorsque la source ne fournit pas les observations requises, ou développer et évaluer explicitement un autre contrat de modèle ; retirer une caractéristique sans réentraînement invaliderait le modèle enregistré.

À la collecte de résultats Spark vers Python, les timestamps naïfs sont convertis depuis le fuseau de l'hôte vers UTC avec `astimezone`, plutôt que réétiquetés UTC. Ce choix préserve les instants, notamment lorsque le fuseau local est à l'heure d'été.

## Stockage et restitution

Les migrations `005_forecast_publication` et `006_forecast_coverage` ajoutent `forecast_runs` : modèle, émission, génération, profil, nombres attendu/publié, empreintes et snapshot JSON des entrées. La migration `007_forecast_horizon` vérifie les indices de la grille, y compris lorsqu'une cible est absente ; les prévisions ne sont pas renumérotées pour combler un trou. Les valeurs sont stockées dans `fact_forecast`. Un verrou transactionnel sérialise les publications ; métadonnées et prédictions sont insérées dans la même transaction. Tout échec annule le lot. Une même clé modèle/origine et les mêmes valeurs sont réutilisées ; modifier des valeurs déjà publiées est refusé.

Les prédictions négatives, NaN et infinies sont refusées, sans correction artificielle. Une génération arrivée trop tard pour sa première cible est refusée. Aucun intervalle de prédiction n'est inventé : les bornes restent NULL.

L'API `/api/v1/forecasts/latest` sélectionne une seule paire modèle/origine et expose `experimental_forecast`, la provenance, la couverture et l'expiration. Son rôle PostgreSQL reste en lecture seule. Le CLI utilise le compte propriétaire local existant ; un rôle d'écriture dédié reste à préparer pour une exploitation durable.

Streamlit affiche courbe, statistiques, dates, modèle, tableau et export CSV. Les filtres de l'historique ne filtrent pas les prévisions. L'expiration est affichée sans lancer de génération cachée au rafraîchissement.

## Reproduction

Après installation des environnements et démarrage de PostgreSQL et MLflow :

```sh
make migrate
make reader
MLFLOW_TRACKING_URI=http://127.0.0.1:15001 make forecast RUN=0923399adbe14dc596cd267a9345a6c3
```

Si des entrées manquent, collecter les journées nécessaires via le collecteur Elexon existant, puis exécuter Bronze et le worker Delta. Pour autoriser explicitement une restitution partielle :

```sh
MLFLOW_TRACKING_URI=http://127.0.0.1:15001 make forecast RUN=0923399adbe14dc596cd267a9345a6c3 ALLOW_PARTIAL=1
```

Adapter l'URI au serveur MLflow utilisé. Chaque invocation choisit une nouvelle origine et conserve les anciennes publications. Aucun entraînement, collecte ou lancement périodique n'est implicite.

## Validation réelle du 28 décembre 2026

La collecte du 20 au 28 décembre, puis Bronze → Delta/Silver avec neuf contrôles GX → Gold → PostgreSQL, a porté l'entrepôt à **17 954 observations uniques**, sans quarantaine ; chargement `eafc97d9964348daad40490e8172fcde`. Une relecture Elexon par journée a confirmé les trous ; ces réponses brutes supplémentaires sont conservées dans `data/batch/`.

La tentative stricte a été refusée avec 22 / 48 cibles éligibles. Le mode partiel explicite a ensuite publié le run expérimental du modèle `0923399adbe14dc596cd267a9345a6c3`, origine **28 décembre à 16:02:50 UTC**, génération à 16:03:00 UTC. La grille va du 28 décembre à 16:30 au 29 décembre à 16:00 UTC : **22 estimations, soit 45,83 % de couverture**, 26 absentes. Les valeurs disponibles vont de 25 594,71 à 38 278,79 MW ; ce sont des estimations, pas des mesures Elexon ni des performances constatées.

L'API réelle a retourné les 22 timestamps distincts et un horizon non expiré lors du contrôle. AppTest a ouvert les sept onglets sans exception et trouvé `22 / 48`. Le navigateur a affiché la courbe avec ses trous. Les 99 tests unitaires, dix tests ML et huit tests PostgreSQL ont réussi. Les tests de publication utilisent des valeurs synthétiques uniquement dans un schéma jetable ; ils couvrent idempotence, refus d'écrasement, rollback et couverture partielle.

Preuves : `data/forecasts/2026-12-28/` et `reports/assets/forecasting-published-2026-12-28.png`. La génération reste ponctuelle. Couverture complète, automatisation des émissions, évaluation prospective après arrivée des mesures et calibration des intervalles restent à réaliser.
