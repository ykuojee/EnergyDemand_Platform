# Première expérience de prévision

Le profil historique décrit ci-dessous reste reproductible avec `--feature-set legacy` (valeur par défaut). Le profil amélioré `weekly_calendar`, évalué le 28 décembre 2026, est documenté en fin de page.

Depuis le 28 décembre, un chemin d'inférence publie aussi des prévisions **expérimentales**, distinctes d'une promotion opérationnelle. Voir le [guide de publication](forecast-publication.md) pour les commandes, la couverture partielle et la validation réelle. Les descriptions de non-publication des premières expériences ci-dessous correspondent à leur état lors de ces essais historiques.

L'objectif est de prévoir la demande ATL à un instant cible à partir d'une origine située 24 heures avant. Le premier modèle est une régression linéaire Spark MLlib. Ses caractéristiques sont la demande observée 48 heures avant la cible, l'heure, la minute et le jour de semaine de la cible en heure de Londres. La baseline utilise seulement cette même demande observée 48 heures avant la cible. Les métriques sont la MAE et la RMSE en MW : plus elles sont faibles, plus l'erreur est faible.

La jointure utilise un instant exact : une demi-heure manquante n'est pas remplacée par une observation voisine. Une caractéristique est exclue si sa date de publication est absente ou postérieure à l'origine de prévision. L'entraînement utilise seulement les cibles antérieures au seuil et publiées au plus tard à ce seuil ; les origines de test commencent au seuil. Cela laisse un intervalle de 24 heures entre les cibles d'entraînement et celles du test.

La table contient toutefois uniquement les dernières révisions retenues. Même avec ces filtres, elle ne restitue pas toutes les valeurs connues à chaque date passée ; la sélection des révisions peut introduire un biais. Ce test ne prouve donc ni les performances d'un modèle qui aurait réellement tourné à l'époque, ni ses performances futures. La série comporte aussi des trous et une longue interruption ; les exemples non appariés sont exclus. Une seule fenêtre et une seule séparation ne suffisent pas à comparer durablement les modèles.

## Reproduction locale

Avec PostgreSQL démarré, le rôle `energy_reader` créé par `make reader` et les observations de janvier 2025 chargées :

```sh
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -m energy.ml.train \
  --start 2025-01-01T00:00:00Z --end 2025-02-01T00:00:00Z \
  --cutoff 2025-01-24T00:00:00Z --output data/ml/experiment-2025-01-v2
```

Le dossier de sortie doit être nouveau. Il contient le modèle Spark et `metrics.json`, avec le SHA-256 des lignes et publications utilisées. Les résultats ne sont comparables que si les données et paramètres sont identiques. Les identifiants PostgreSQL personnalisés doivent être exportés comme pour le dashboard. Aucun résultat n'est automatiquement publié dans l'API ou le dashboard.

Lors du premier essai documenté, le modèle avait une MAE de 2 622,6 MW et la baseline une MAE de 2 570,8 MW sur 289 exemples de test ; le modèle était moins bon sur ce critère. La RMSE était respectivement de 3 517,7 MW et 3 601,2 MW. Il s'agit de mesures locales rétrospectives, pas d'un résultat généralisable.

## Backtest à plusieurs fenêtres et MLflow

Le nouveau protocole compare deux modèles Spark MLlib, régression linéaire et forêt aléatoire, sur trois fenêtres chronologiques croissantes. Un seul modèle MLlib est choisi selon la MAE de validation pondérée par le nombre d'observations ; la baseline est calculée sur les mêmes observations et comparée séparément. Une dernière période, non utilisée pour choisir entre les deux modèles MLlib, sert au test final. Les caractéristiques restent la demande à cible moins 48 h et le calendrier de Londres ; il n'y a pas de variable météo. Le modèle n'est pas promu automatiquement.

Sur les données réellement disponibles du 1 janvier au 31 janvier 2025 à 00 h UTC incluses, le run MLflow `3afc3e649602400e8faa5c3173ecc272` utilise 1 439 observations source. La MAE pondérée des trois validations est de **2 946,5 MW pour la baseline**, **3 770,2 MW pour la régression** et **3 435,3 MW pour la forêt**. La forêt est donc retenue parmi les modèles MLlib pour le test final, mais la baseline est meilleure sur la validation globale.

Sur les 289 exemples de la période finale, la forêt atteint une MAE de **2 016,4 MW** et une RMSE de **2 542,8 MW**, contre respectivement **2 570,8 MW** et **3 601,2 MW** pour la baseline. Ce seul test final ne suffit pas à conclure que la forêt est durablement meilleure. Une fenêtre de validation a une couverture éligible de 97,2 % ; les deux autres et le test final atteignent 100 % selon leurs bornes respectives. Ces pourcentages concernent les exemples utilisables, pas la qualité globale des données. La reconstruction exacte des versions disponibles historiquement et des tests sur davantage de saisons restent nécessaires.

MLflow conserve les paramètres, la signature des données et du code, les métriques, `report.json` et le modèle Spark sérialisé. L'artefact du run a été téléchargé et rechargé sur l'hôte ; les métriques de test recalculées concordent. C'est un artefact de modèle Spark, pas un modèle enregistré ou déployé en production.

## Lancer et vérifier

```sh
make setup-compliance
make up-ml
make test-ml
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 MLFLOW_TRACKING_URI=http://127.0.0.1:15000 .venv-compliance/bin/python -m energy.ml.backtest \
  --start 2025-01-01T00:00:00Z --end 2025-01-31T00:30:00Z \
  --validation-cutoff 2025-01-10T00:00:00Z --validation-cutoff 2025-01-15T00:00:00Z \
  --validation-cutoff 2025-01-20T00:00:00Z --holdout-cutoff 2025-01-24T00:00:00Z
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 MLFLOW_TRACKING_URI=http://127.0.0.1:15000 .venv-compliance/bin/python scripts/verify_mlflow_model.py --run <id-mlflow>
```

Le serveur MLflow local est accessible sur `http://127.0.0.1:15000`. Il utilise SQLite et un volume Docker pour ses artefacts ; cette configuration locale sans authentification n'est pas une configuration de production. La vérification refuse de comparer les métriques si les données source en base ont changé depuis le run.

Le DAG Airflow `energy_full_manual` enchaîne le pilote Delta, le chargement PostgreSQL et ce backtest MLflow ; il a été testé ponctuellement. Il est manuel et en pause : NiFi reste externe et aucune exécution périodique n'est démontrée. Les paramètres par défaut reproduisent les dates ci-dessus ; ils peuvent être fournis dans la configuration du DAG. Les prévisions ne sont pas publiées dans le dashboard.
# Couverture historique 2025

Après collecte Elexon et chargement du snapshot Silver `137a63e0f137d985b32ddb94d7992e225281b65b103a0eb52831d08b60f64e06`, la période UTC du 1er janvier 2025 inclus au 1er janvier 2026 exclu comporte 17 491 observations sur 17 520 demi-heures attendues (99,83 %). Les 29 observations absentes ne sont pas inventées ni interpolées. L'analyse inclut les bornes et les manques par mois :

```bash
PYTHONPATH=src .venv/bin/python -m energy.ml.coverage --start 2025-01-01T00:00:00Z --end 2026-01-01T00:00:00Z
```

Cet outil lit les faits ATL présents dans PostgreSQL avec le rôle lecteur. La couverture peut changer si l'entrepôt est actualisé. Elle ne prouve pas que chaque dernière révision était connue à l'époque de la prévision. Le chargement initial utilisait Parquet ; le parcours Delta sur cet historique a ensuite été validé manuellement, voir `docs/conformite-professeur.md`.

## Évaluation multi-saisons du 21 décembre 2026

Le run MLflow `5ce28cb9ba354138825e1e788d349a7b` compare trois fenêtres chronologiques et conserve novembre–décembre 2025 pour le test final. Sur les fenêtres de validation, les MAE pondérées sont de 3 033,84 MW pour la baseline, 3 038,33 MW pour la régression et 3 079,85 MW pour la forêt. La baseline gagne cette comparaison globale. La régression, retenue parmi les deux modèles MLlib, obtient 2 952,09 MW contre 3 067,43 MW pour la baseline sur 2 874 exemples finaux. Le rechargement du modèle MLflow et le recalcul des métriques ont réussi. Ces scores sont rétrospectifs et ne sont pas une garantie opérationnelle : les dernières révisions ne reconstituent pas exactement les informations disponibles à chaque origine. Aucun modèle n'est promu.

```bash
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 MLFLOW_TRACKING_URI=http://127.0.0.1:15000 .venv-compliance/bin/python -m energy.ml.backtest --start 2025-01-01T00:00:00Z --end 2026-01-01T00:00:00Z --validation-cutoff 2025-04-01T00:00:00Z --validation-cutoff 2025-07-01T00:00:00Z --validation-cutoff 2025-10-01T00:00:00Z --holdout-cutoff 2025-11-01T00:00:00Z
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 MLFLOW_TRACKING_URI=http://127.0.0.1:15000 .venv-compliance/bin/python scripts/verify_mlflow_model.py --run 5ce28cb9ba354138825e1e788d349a7b
```

## Amélioration hebdomadaire et calendrier cyclique — 28 décembre 2026

Le profil `weekly_calendar` ajoute la demande à cible moins 168 heures aux observations à cible moins 48 heures. Une semaine précédente aide à représenter le rythme récurrent des jours ouvrés et du week-end. Les deux jointures utilisent des timestamps UTC exacts ; une observation absente n'est ni interpolée ni remplacée par sa voisine. Chaque publication doit être connue à l'origine, située 24 heures avant la cible. Le décalage hebdomadaire est de 168 heures UTC : autour du changement d'heure, il ne représente pas nécessairement la même heure locale londonienne.

L'heure locale, incluant la demi-heure, et le jour de semaine sont encodés par sinus et cosinus. Cela représente la proximité entre la fin et le début d'un cycle, au lieu de traiter les nombres d'heure comme une échelle linéaire. Le profil comporte six caractéristiques : demande à −48 h, demande à −168 h, sinus/cosinus de l'heure et sinus/cosinus du jour de semaine. Aucune variable météo ni donnée future n'est ajoutée.

Le backtest compare régression et forêt aux deux baselines sur **exactement les mêmes exemples éligibles**. Les anciennes expériences utilisent davantage d'exemples lorsqu'une observation à −168 h manque ; une comparaison directe avec leurs scores ne serait donc pas une comparaison à échantillon identique. La sélection entre les modèles MLlib utilise seulement la MAE de validation pondérée ; les baselines restent comparées séparément et aucune promotion automatique n'est effectuée.

Le run réel MLflow `0923399adbe14dc596cd267a9345a6c3` a lu les 17 491 observations Elexon 2025 déjà dans PostgreSQL, identifiées par SHA-256 `587e1d4f0cd505f7b5d3c199aac4bb347876c8dfcac14a496eb245d0d378ce36`. Les fenêtres de validation commencent en avril, juillet et octobre ; la période finale commence le 1er novembre, avec un embargo de 24 heures. Les paramètres des estimateurs restent identiques aux expériences précédentes.

| Méthode | MAE de validation pondérée (MW) | MAE finale (MW) |
| --- | ---: | ---: |
| Baseline à −48 h | 3 034,20 | 3 068,30 |
| Baseline à −168 h | 2 573,55 | 2 777,42 |
| Régression avec le nouveau profil | **2 433,66** | **2 446,92** |
| Forêt avec le nouveau profil | 2 714,63 | Non évaluée sur la période finale |

La régression gagne la validation globale, baselines comprises. Sur les 2 871 exemples finaux, sa MAE est inférieure de **11,90 %** à celle de la baseline hebdomadaire et de **20,25 %** à celle de la baseline à −48 h. Sa RMSE finale est de 3 158,32 MW. La couverture des exemples éligibles finaux est de 99,6875 % (2 871 / 2 880), sans imputation. Le modèle téléchargé depuis MLflow a reproduit la MAE, la RMSE et le nombre de lignes.

Ces résultats constituent une amélioration rétrospective mesurée. La période finale de 2025 a déjà été examinée dans des versions précédentes ; elle ne constitue pas un nouvel échantillon indépendant pour toute la démarche de conception. Les dernières révisions source ne reconstituent toujours pas toutes les informations disponibles à chaque origine. Une période prospective supplémentaire est nécessaire avant une décision de promotion ; le modèle reste `not_promoted` et n'est pas publié dans l'interface.

### Reproduction du profil amélioré

Le serveur Energy utilisé lors de cet essai est sur le port **15001**, le port 15000 étant occupé par un autre service. Exporter l'URI du serveur réellement utilisé. Les données 2025 doivent déjà être chargées et le rôle lecteur disponible :

```sh
make test-ml
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 MLFLOW_TRACKING_URI=http://127.0.0.1:15001 .venv-compliance/bin/python -m energy.ml.backtest \
  --start 2025-01-01T00:00:00Z --end 2026-01-01T00:00:00Z \
  --validation-cutoff 2025-04-01T00:00:00Z --validation-cutoff 2025-07-01T00:00:00Z \
  --validation-cutoff 2025-10-01T00:00:00Z --holdout-cutoff 2025-11-01T00:00:00Z \
  --feature-set weekly_calendar
PYTHONPATH=src SPARK_LOCAL_IP=127.0.0.1 MLFLOW_TRACKING_URI=http://127.0.0.1:15001 .venv-compliance/bin/python scripts/verify_mlflow_model.py \
  --run 0923399adbe14dc596cd267a9345a6c3
```

Le DAG accepte aussi `"feature_set": "weekly_calendar"` dans sa configuration, avec les mêmes dates multi-saisons. Son profil par défaut reste `legacy` : le nouveau décalage de sept jours réduit l'historique éligible et les dates de janvier par défaut ne donnent pas assez d'exemples d'entraînement au premier seuil. Les paramètres inconnus sont refusés avant lancement du sous-processus. L'option du DAG a été testée hors réseau ; aucun nouveau DAG complet n'a été exécuté pour ce profil.

Les 90 tests unitaires et neuf tests ML hors réseau ont réussi. Les fixtures synthétiques servent uniquement aux tests : décalage exact, refus des publications tardives/absentes, passage à l'heure d'été et comparaison sur une fenêtre commune. Les preuves réelles de l'expérience sont conservées dans `data/ml/weekly-calendar-2026-12-28/`, hors Git, ainsi que dans MLflow.
