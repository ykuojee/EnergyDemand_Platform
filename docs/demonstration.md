# Démonstration locale du projet

Ce scénario montre une collecte Elexon réelle, son traitement et sa restitution. Il décrit un essai manuel et borné ; il ne prouve pas une installation vierge ni une collecte continue.

Le worker d'actualisation automatique est présenté dans `docs/continuous-delivery.md`. Il permet d'automatiser les livraisons Delta entre les nouvelles entrées confirmées et PostgreSQL ; son processus reste à démarrer séparément.

## Avant la présentation

1. Démarrer Docker Desktop et vérifier les ports des services. La documentation de démarrage est dans `README.md` et `docs/nifi.md` ; les secrets restent dans l'environnement local.
2. Ouvrir Streamlit sur `http://127.0.0.1:18502/` et vérifier que l'API est prête sur `http://127.0.0.1:18081/ready`.
3. Vérifier que Kafka, MinIO et NiFi sont démarrés, puis examiner l'état du flux : `.venv/bin/python scripts/manage_nifi_pilot.py status`. Ne pas réinitialiser les volumes, topics ou offsets.
4. Démarrer le pont avec `make nifi-bridge` dans un terminal ; démarrer ensuite le flux avec `.venv/bin/python scripts/manage_nifi_pilot.py start`. Attendre un message `published` du pont, puis arrêter le flux avec `.venv/bin/python scripts/manage_nifi_pilot.py stop` et arrêter le pont avec Ctrl-C. Les réponses peuvent se recouvrir : les messages publiés ne sont pas des observations distinctes.
5. Exécuter `make structured ONCE=1`, puis `make reconcile` et noter le `snapshot_id`. Exécuter `make verify-silver SNAPSHOT=<id>`. Une vérification satisfaisante indique notamment zéro clé dupliquée et zéro ligne invalide ; lire aussi les lacunes signalées.
6. Exécuter `make gold SNAPSHOT=<id>`, noter le `gold_id`, puis `make warehouse-load SNAPSHOT=<id>` et `make verify-gold-warehouse GOLD=<id-gold>`. Ne pas lancer simultanément plusieurs publications.
7. Dans Streamlit, choisir la période, cliquer sur **Refresh data**, montrer la dernière observation, sa date, sa fraîcheur et la couverture ; ensuite présenter **Decision Cube**. Une mesure ancienne ou une couverture partielle doivent rester visibles et être expliquées.

Le chemin ci-dessus utilise les snapshots Parquet. Le parcours Delta et les contrôles Great Expectations disposent de commandes séparées dans `docs/conformite-professeur.md`. Le DAG `energy_full_manual` ne démarre pas NiFi et ne constitue pas une démonstration automatique de bout en bout.

## Parcours Delta et Great Expectations

Arrêter la collecte et les autres publications pendant cette séquence. Kafka et NiFi ne sont pas nécessaires pour relire les objets et preuves déjà archivés dans MinIO. MinIO et PostgreSQL doivent être disponibles, ainsi que l'environnement `.venv-compliance` décrit dans `docs/conformite-professeur.md`.

1. Exécuter `make delta-bronze` et conserver le `snapshot_id` Bronze. Le nombre de `records` représente des objets et preuves, pas des observations distinctes.
2. Exécuter `make delta-silver-chain BRONZE=<id-bronze>`. Vérifier le statut final, les neuf contrôles Great Expectations et la quarantaine, puis conserver le `run_id` Silver.
3. Exécuter `make verify-delta-silver SILVER_RUN=<id-silver> REFERENCE=<id-parquet>`. La référence doit correspondre aux mêmes sources et lots confirmés. Arrêter le parcours si les lignes diffèrent.
4. Exécuter `make delta-gold-chain SILVER_RUN=<id-silver> REFERENCE=<id-parquet>`. Le processus compare les trois tables horaires, journalières et hebdomadaires. Conserver le champ `prefix` complet retourné.
5. Exécuter `make delta-warehouse SILVER_RUN=<id-silver> GOLD_PREFIX=<prefix-gold>`. Le chargeur vérifie les manifests, les agrégats et l'intégralité des faits avant de confirmer la transaction.
6. Exécuter `make verify-gold-warehouse GOLD=<id-gold-parquet>` avec le Gold Parquet correspondant à la référence, pour comparer indépendamment les indicateurs SQL. Vérifier ensuite l'API et l'affichage Streamlit.

### Résultat terminé le 27 décembre 2026

| Élément | Identifiant ou résultat |
|---|---|
| Bronze Delta | `005a3ebf18117b5d43c5ed6d1c21bc9ca4e478eb7d084cae15b6c62a5d9d07e1` |
| Silver Delta | `c1cf3db8bfad9baa4fcb58928c79b12e7292aa4f13a9c75f1819f8a936ada142` |
| Référence Silver Parquet | `00d6abfac61e603cd13009773e648b1a65128fdc8041e436ad7c0949e683560c` |
| Qualité Silver | 17 806 observations, zéro ligne en quarantaine, neuf contrôles GX réussis |
| Transformation Gold Delta | `04717a8110042d9ae1cdd08911614afc7e62a3a540a129c486162ef23d2b542e` |
| Gold Delta comparé | 8 967 heures, 378 jours, 57 semaines |
| Chargement PostgreSQL | `160ccc4466f44917826a5304f7a259a4`, 17 806 lignes, succès |
| Gold Parquet pour contrôle SQL | `6d0e52f6c2cc62e6c664191fd0d1e1ba1d66b60d5b31468f6f7761d1e2025c4e` |
| Contrôle SQL après chargement | 378 journées concordantes |

L'API et Streamlit ont affiché 31 425 MW au 26 décembre à 20 h UTC, avec une mesure signalée ancienne et une couverture de 28,6 % sur la période sélectionnée du 20 au 26 décembre. Les résultats illustrent un snapshot réel borné ; aucune collecte continue ni nouvelle expérience ML n'a été validée durant cet essai.

## Exemple observé le 26 décembre 2026

L'API a présenté 31 425 MW à 20 h UTC, avec un indicateur de fraîcheur « stale ». Le snapshot Silver vérifié contenait 17 806 observations et la comparaison Gold–PostgreSQL portait sur 378 journées. Les résultats dépendent des données et de la date de l'essai.

En cas d'échec `UnknownHostException` dans NiFi, arrêter le flux, vérifier la résolution DNS et l'accès à `data.elexon.co.uk` depuis le conteneur et depuis l'hôte, puis relancer uniquement après rétablissement. Ne pas supprimer les files de reprise. Si une étape échoue, conserver les preuves et ne pas annoncer une réussite de bout en bout.
