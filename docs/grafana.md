# Monitoring Grafana local

Le profil `monitoring` lance Grafana OSS 11.6.3 sur ARM64 avec un volume persistant. Son tableau de bord est provisionné depuis les fichiers du dépôt ; PostgreSQL est interrogé avec le rôle `energy_reader` en lecture seule. Il s'agit d'un premier tableau de bord de supervision des données et des chargements de l'entrepôt, et non d'une supervision complète des services.

```sh
make up-monitoring
make verify-monitoring
```

Ouvrir [Energy Platform Monitoring](http://127.0.0.1:13000/d/energy-monitoring/energy-platform-monitoring). Par défaut, la connexion locale initiale utilise l'utilisateur `energy_admin` et le mot de passe `energy_local_change_me` ; `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` et `GRAFANA_PORT` permettent de les configurer dans l'environnement ou un fichier `.env` non suivi. Ces identifiants sont destinés exclusivement au développement local ; le port est lié à `127.0.0.1`. Grafana initialise le compte administrateur lors de la création de son volume : changer ces variables ultérieurement ne modifie pas automatiquement un compte existant. Ne pas effacer le volume pour changer un mot de passe ; utiliser la procédure Grafana appropriée.

## Lire les indicateurs

- **Latest observation age** : âge de l'observation ATL la plus récente présente dans l'entrepôt. Le rouge commence à 90 minutes ; cet indicateur ne mesure pas la disponibilité de l'API Elexon ni celle de Kafka.
- **Coverage / Missing slots — last 7 days** : 336 demi-heures UTC terminées avant la borne de demi-heure courante. Ces deux panneaux utilisent toujours cette fenêtre, même si la période du dashboard est modifiée. Les couleurs de couverture sont rouges sous 95 %, orange de 95 à moins de 99 %, puis vertes ; ces seuils de visualisation sont des choix locaux, pas des objectifs validés.
- **Actual electricity demand** : observations Elexon en MW sur la période sélectionnée. Les demi-heures absentes sont représentées par des valeurs nulles, sans interpolation.
- **Daily data coverage** : couverture par journée civile de Londres, tenant compte des journées de 46 ou 50 demi-heures. Les jours sans observation apparaissent à zéro ; une journée en cours ou partielle peut être incomplète.
- **Warehouse load history** : chargements consignés dans `pipeline_runs`, avec statut et type d'erreur lorsqu'il est enregistré. Un résultat vide signifie qu'aucune exécution n'est enregistrée dans la période sélectionnée ; cela ne prouve pas que les autres composants fonctionnent.

La période affichée par défaut est de 30 jours et le fuseau est UTC. Sélectionner une plage en 2025 pour explorer l'historique ; la génération de créneaux SQL dépend de la durée choisie et n'est pas un traitement distribué. Le dashboard se rafraîchit chaque minute mais ne démarre pas la collecte. Les indicateurs reflètent l'état de l'entrepôt, pas nécessairement l'état instantané de la source.

`make verify-monitoring` vérifie l'API Grafana, la source et les requêtes des sept panneaux, notamment sur janvier 2025 ; il vérifie aussi la cohérence de couverture et compte les chargements récents. Il utilise les mêmes variables Grafana que ci-dessus et exige des données historiques pour les panneaux d'historique. L'essai du 21 décembre 2026 a réussi, avec 11 chargements d'entrepôt enregistrés sur les 30 derniers jours.

## Observations réseau des services

Le tableau [Energy Service Observations](http://127.0.0.1:13000/d/energy-services/energy-service-observations) présente les dernières observations du collecteur local et leur historique. `make up-monitoring` applique la migration, configure le lecteur et un rôle dédié à l'insertion des observations, puis démarre Grafana et le collecteur. Il ne démarre pas Kafka, NiFi, Airflow, Spark ou la collecte Elexon. Relancer `make verify-services` après le démarrage pour vérifier les panneaux, la fraîcheur des échantillons et les privilèges essentiels du compte de collecte.

Le collecteur n'a pas accès au socket Docker. Il teste les connexions TCP Kafka et NiFi : **joignable ne signifie pas que le protocole, les flux NiFi ou les consommateurs Kafka fonctionnent**. Pour l'API Energy, MinIO, MLflow, Grafana et l'interface web Airflow, il interroge leurs endpoints HTTP locaux. L'état du scheduler est repris de la réponse `/health` d'Airflow lorsqu'elle est lisible ; il reste inconnu sinon. Spark Streaming n'a pas d'endpoint de santé configuré et reste explicitement `unknown`. Aucun de ces tests ne prouve qu'un traitement produit des données fraîches.

Le collecteur échantillonne par défaut toutes les 30 secondes ; `MONITOR_INTERVAL_SECONDS` accepte 10 à 60 secondes. Un seul timestamp est affecté à la fin du cycle de sondes. Une mesure absente, vieille de plus de 90 secondes ou dans le futur est affichée `unknown` dans le tableau courant ; l'historique montre les valeurs enregistrées, sans prétendre reconstruire les périodes sans échantillon. Une coupure PostgreSQL empêche l'enregistrement et peut aussi rendre le tableau indisponible. Les observations sont ajoutées à PostgreSQL sans politique automatique de rétention ; surveiller la croissance et définir une rétention avant un usage prolongé. Les messages enregistrés sont génériques et ne contiennent ni corps de réponse ni identifiants.

Les valeurs `ENERGY_MONITOR_USER` et `ENERGY_MONITOR_PASSWORD` configurent le compte de collecte local. La commande `make monitor-role` crée le rôle si nécessaire et lui accorde uniquement `INSERT` sur `service_probe_samples` ; elle refuse des privilèges d'écriture inattendus et les rôles déjà utilisés pour le propriétaire ou le lecteur. Comme pour le compte lecteur existant, les valeurs par défaut sont réservées au développement local. Les scripts Python lancés sur l'hôte lisent leurs variables d'environnement : si elles sont personnalisées dans `.env`, les exporter également pour ces commandes. Ne pas exposer ces services ou mots de passe de développement sur un réseau public.

Le 26 décembre 2026, l'arrêt temporaire puis le redémarrage de l'API Energy ont produit `reachable → unreachable → reachable` dans les observations réelles. Un autre test utilise un serveur HTTP jetable et une table temporaire annulée en fin de transaction. Ces essais ne démontrent pas la reprise d'Airflow, de Kafka, de NiFi ou de Spark ; aucune alerte automatique ni notification n'est configurée.
