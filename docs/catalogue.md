# Catalogue de métadonnées local

Le catalogue est un inventaire **maintenu manuellement** dans `src/energy/catalog.json` et versionné avec le code. Il documente 13 ressources du projet : l'API Elexon, les captures batch, streaming et NiFi, les couches Delta et Parquet Bronze/Silver/Gold, les faits PostgreSQL, le cube, la table de prévisions et les expériences MLflow. Il décrit un sous-ensemble de champs utiles ; il n'est pas un dictionnaire exhaustif et ne découvre pas les ressources automatiquement.

Chaque fiche indique un identifiant stable, un nom, une couche, une technologie, un emplacement ou motif d'emplacement, le grain, une description, les conditions de mise à jour et, le cas échéant, les champs documentés. Les relations amont portent un libellé comme `input`, `capture` ou `validation reference`. Elles décrivent des parcours pris en charge, et non une preuve qu'une exécution particulière ou qu'une collecte en continu a eu lieu. Le catalogue ne contient pas d'identifiants secrets, ne prouve pas qu'un modèle est promu et ne valide pas les mesures métier.

## Consultation

Ouvrir [le dashboard Streamlit](http://127.0.0.1:18502), onglet **Data Catalog**, puis choisir une ressource. L'interface affiche sa fiche, ses champs documentés et ses liens amont. L'API en lecture seule expose également :

```text
GET /api/v1/catalog
GET /api/v1/catalog/{asset_id}
```

Ces points d'entrée renvoient les métadonnées locales, sans contrôler en direct si les données sont présentes. Un identifiant inconnu retourne 404. La liste et les détails ne nécessitent pas une connexion PostgreSQL, contrairement à la vérification du schéma ci-dessous.

## Maintenance et vérification

Lorsqu'un schéma ou pipeline change, mettre à jour `src/energy/catalog.json` dans le même changement. Chaque champ décrit doit être étayé par le schéma, le contrat ou le traitement correspondant ; ne pas supposer les valeurs, propriétaires, licences ou politiques de rétention manquants. Ajouter les relations uniquement lorsqu'elles correspondent aux traitements présents, en distinguant entrée et référence de validation.

```sh
make test
make verify-catalog
```

Les tests hors réseau vérifient la structure, l'unicité, les références et l'absence de cycles. `make verify-catalog` utilise le rôle PostgreSQL en lecture seule et compare les champs et types documentés de `public.fact_demand`, `public.vw_demand_cube` et `public.fact_forecast` à `information_schema.columns`. Le 21 décembre 2026, les 14 champs documentés de ces trois objets correspondaient au schéma observé ; cette vérification ne contrôle ni tous les champs, ni MinIO, Kafka, MLflow ou l'API Elexon. Les 13 fiches ont aussi été lues et vérifiées via l'API locale.

Ce premier catalogue n'est pas une plateforme dédiée de gouvernance : il n'offre pas d'inventaire automatique, de lignage au niveau des exécutions, de gestion de propriétaires ou de classification. La sécurité et la conformité RGPD demandées par le professeur restent à étudier et à valider séparément ; la présence de ce catalogue ne constitue pas une preuve de conformité.
