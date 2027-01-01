# Contrat de données ATL

## Source et périmètre

L'[endpoint Elexon](https://bmrs.elexon.co.uk/api-documentation/endpoint/demand/actual/total) fournit ATL/B0610, charge totale réelle par zone d'enchère, avec une fenêtre maximale de sept jours. L'API est [publique sans clé](https://developer.data.elexon.co.uk/). Elexon décrit la [demande de Grande-Bretagne et les données de charge totale](https://bmrs.elexon.co.uk/demand). L'[ENTSO-E, section 6.2](https://eepublicdownloads.entsoe.eu/clean-documents/pre2015/resources/Transparency/MoP_Ref_13_-_EMFIP_-_Consolidated_BRS_v1r1.pdf#page=33), définit la charge réelle de l'article 6.1.a en MW ; l'[interface Elexon](https://bscdocs.elexon.co.uk/bsc-module/interface-definition-documents/neta-interface-definition-and-design-document-part-1-interfaces-with-bsc-parties-and-their-agents) associe cet article à la charge totale réelle par zone. Sur cette base, `quantity` est interprété en MW pour ATL. Ce n'est ni INDO, ni une énergie MWh.

L'endpoint observé ne renvoie aucun code de zone dans son JSON. Le projet traite cette réponse comme une série Elexon unique pour la Grande-Bretagne, en s'appuyant sur le périmètre décrit par Elexon, mais ne peut pas vérifier un code de zone pour chaque ligne. Ne pas fusionner cette série avec d'autres zones ou avec INDO sans vérification supplémentaire.

## Réponse réelle observée

La requête `from=2025-01-01&to=2025-01-02&format=json` a retourné 49 éléments, avec `metadata.datasets=["ATL"]`. Extrait réel :

```json
{"publishTime":"2025-01-02T00:55:06Z","startTime":"2025-01-02T00:00:00Z","settlementDate":"2025-01-02","settlementPeriod":1,"quantity":30376.0}
```

La borne finale apparaît dans cette réponse ; le code conserve donc les réponses aux fenêtres adjacentes et déduplique les observations. L'inclusivité générale et l'historique maximal ne sont pas garantis par cette seule observation. Entre le 1 et le 31 janvier 2025, deux instants manquent dans les réponses obtenues : 21 janvier 11 h 30 et 12 h 00 UTC. Cela ne prouve pas leur absence définitive chez Elexon. Aucune valeur n'est inventée.

## Dictionnaire Silver `atl-v1`

| Champ | Type Spark | Signification |
|---|---|---|
| `dataset_id` | string | `ATL` |
| `event_time_utc` | timestamp | Début de la période en UTC, clé avec `dataset_id` |
| `publish_time_utc` | timestamp nullable | Publication Elexon |
| `ingested_at_utc` | timestamp | Heure d'ingestion de la réponse Bronze retenue |
| `settlement_date` | date | Date locale Europe/London |
| `settlement_period` | int | Demi-heure de la journée locale, 1 à 46, 48 ou 50 selon la date |
| `demand_mw` | double | Charge totale réelle, MW |
| `source` | string | `rest` pour ce pipeline batch |
| `payload_hash` | string | SHA-256 du JSON canonisé de la ligne d'origine |
| `schema_version` | string | `1` |
| `is_simulated` | boolean | `false` pour REST batch |
| `event_date_utc` | date | Partition calculée en UTC |

Pour une même clé, la publication la plus récente gagne ; en cas d'égalité, le hash décroissant départage les valeurs, puis l'ingestion la plus ancienne départage les copies identiques. Ce choix déterministe ne reconstitue pas une vérité « as-of » historique si Elexon ne fournit pas toutes les anciennes révisions. Bronze garde les réponses reçues. Les valeurs nulles obligatoires, les timestamps sans fuseau, les périodes incohérentes, les valeurs négatives ou non finies sont mises en quarantaine ; les pics positifs ne sont pas supprimés. Les fichiers Silver sont des snapshots complets immuables et leur manifest est publié en dernier. Chaque traitement doit utiliser un manifest précis, sans concaténer plusieurs snapshots.

Les timestamps sont en UTC. La date et la période de règlement sont vérifiées en heure de Londres, y compris les jours de changement d'heure ; la clé UTC distingue les heures locales répétées. La mesure est une puissance : l'intégration en MWh exige une durée valable et un contrôle de couverture, non implémentés dans cette phase.

IRIS est un service push AMQP distinct. Selon les [clients officiels Elexon](https://github.com/elexon-data/iris-clients), le sujet identifie le dataset et les données sont alignées avec les API ; la disponibilité effective et le format ATL sur une file configurée restent à vérifier avec un compte. Le client officiel utilise un identifiant client, un secret et une file ; Elexon indique une durée de vie des messages de trois jours et une seule connexion par file. Ces contraintes concernent IRIS, non le polling REST. Les endpoints REST nommés `stream` ne sont pas une connexion IRIS. Aucune réception IRIS n'a été testée dans ce projet.
