# Cube décisionnel de la demande électrique

Le cube est une vue PostgreSQL relationnelle OLAP (`vw_demand_cube`) calculée à partir des faits ATL vérifiés, des dates et des heures locales déjà chargées. La migration `003_demand_cube.sql` utilise des `GROUPING SETS` explicites. Il ne s'agit pas d'un serveur de cube multidimensionnel dédié ni d'une table matérialisée : la vue est recalculée à la lecture et reflète les faits visibles par la transaction. Sur des volumes plus importants, son coût et une éventuelle matérialisation devront être évalués.

## Dimensions et mesures

Les dimensions temporelles sont l'année, le mois, la date, le jour de semaine ISO (lundi = 1) et l'heure, selon le calendrier **Europe/London**. Treize niveaux sont disponibles : total, année, année-mois, année-mois-jour, année-mois-jour-heure, année-mois-heure, année-heure, heure, mois, mois-heure, jour de semaine, jour de semaine-heure et année-mois-jour de semaine-heure. Un niveau est identifié par `cube_level` : on ne doit pas additionner des lignes de niveaux différents car elles résument les mêmes faits.

Chaque groupe contient le nombre d'observations, la somme, la moyenne, le minimum et le maximum de demande en MW ainsi qu'une énergie estimée en MWh. L'estimation fait la somme des demandes observées multipliées par 0,5 heure, en supposant chaque valeur représentative de son intervalle. Elle exclut les créneaux absents et ne représente donc pas nécessairement l'énergie complète de la période. Les moyennes sont calculées directement sur les observations, et non sur des moyennes journalières non pondérées.

Les deux occurrences d'une même heure au passage à l'heure d'hiver conservent chacune leur fait UTC et contribuent au même groupe d'heure locale. Les agrégats ne calculent pas de couverture par groupe : les nombres d'observations doivent être interprétés avec les périodes manquantes et les jours de 46 ou 50 demi-heures. L'année, le mois et le jour locaux peuvent différer des bornes UTC ; comparer les mêmes fenêtres. La qualité technique validée ne constitue pas une validation métier de toutes les valeurs atypiques.

## Utilisation

```sh
make migrate
make reader
make verify-cube
```

Le rôle `energy_reader` dispose d'un accès en lecture à la vue. L'API `GET /api/v1/cube` accepte un `level` parmi les niveaux ci-dessus, ainsi que `year`, `month` et `weekday` uniquement si présents dans ce niveau. Les filtres sont paramétrés ; `limit` est plafonné à 10 000 et `has_more` indique une troncature. Les groupes de haut niveau ne doivent pas être filtrés sur une dimension qu'ils ne contiennent pas.

Dans [Streamlit](http://127.0.0.1:18502), l'onglet **Decision Cube** permet de choisir une année et un mois, de voir les moyennes mensuelles, le profil par heure et les détails journaliers. Ces filtres sont indépendants des dates de la barre latérale. L'année ayant le plus d'observations est sélectionnée par défaut. Aucune prévision n'est utilisée dans le cube.

## Vérification locale du 21 décembre 2026

`make verify-cube` a relu les faits et les lignes du cube dans une même transaction PostgreSQL en lecture seule et a recalculé indépendamment les 13 niveaux avec les dates Python `Europe/London`. Les six mesures des **12 258 groupes** ont correspondu aux **17 721 faits** présents, avec une tolérance numérique pour les nombres flottants. Un test sur un schéma PostgreSQL temporaire vérifie aussi les deux heures répétées en octobre, les sommes et les moyennes pondérées. L'API et l'onglet Streamlit ont été testés localement avec les données réelles. Ces vérifications ne prouvent ni l'exactitude de chaque mesure source ni la performance à grande échelle.
