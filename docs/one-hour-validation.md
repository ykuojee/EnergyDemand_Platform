# Validation académique sur une heure

La fenêtre retenue est une heure, conformément au choix du trinôme. Elle vérifie le fonctionnement local de la chaîne périodique ; elle ne constitue pas une mesure de disponibilité sur plusieurs jours.

```sh
.venv/bin/python scripts/validate_one_hour.py --output-dir data/validation-1h-NOUVEL-IDENTIFIANT --with-api-outage
```

Le dossier doit être neuf. Docker et les services doivent être démarrés, le DAG `energy_forecast_halfhourly` actif et son modèle explicitement configuré. Les ports locaux correspondent au déploiement documenté. Le script utilise le compte PostgreSQL lecteur. Aucune donnée de test n’est insérée dans l’entrepôt.

Une observation est enregistrée environ chaque minute : disponibilité API et Streamlit, nombres de faits et de clés distinctes, dernières dates d’ingestion et de prévision, cycles Airflow suivis dans `pipeline_runs`, nombre de scores et état des cinq alertes Grafana. Après dix minutes, un sous-processus arrête brièvement l’API, attend le déclenchement Grafana puis restaure l’API et attend la résolution. Une restauration supplémentaire est tentée en fin de scénario. Ne pas fermer Docker ni éteindre le Mac pendant cette opération. Une fermeture forcée du système peut empêcher les blocs de restauration : dans ce cas, relancer `docker compose --profile core --profile dashboard up -d --wait api`.

Les preuves sont `samples.jsonl`, `progress.json`, `outage.log`, `service-alert-recovery.json`, puis `result.json` et `REPORT.md` en fin de test. Le script n’écrase pas un dossier déjà lancé. Les interruptions et écarts d’observation de plus de 90 secondes empêchent de valider une heure continue. Deux débuts de cycles planifiés et au moins une fin réussie sont exigés ; le dernier cycle peut encore être en cours à la clôture. Une ingestion et une publication nouvelles sont vérifiées sans exiger artificiellement de nouvelles mesures Elexon ni de nouveaux scores.

Les alertes de fraîcheur et de couverture peuvent rester actives : leurs états sont conservés dans les preuves. Le test exige des requêtes d’alerte saines, pas la disparition des problèmes de données. Une prévision partielle reste explicitement partielle. Le script n’active pas NiFi ni Spark Streaming : un résultat réussi ne valide donc pas un streaming continu sur cette heure.

Sur macOS, lancer avec `caffeinate -i` devant la commande empêche la veille automatique pendant son exécution ; cela ne protège pas contre la fermeture du capot, un arrêt ou une panne.
