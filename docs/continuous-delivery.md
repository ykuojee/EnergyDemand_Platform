# Actualisation automatique locale

Le worker `energy.processing.delta_worker` surveille les manifests batch et les lots réels confirmés par Spark. Lorsqu'ils changent, il enchaîne Bronze Delta, une référence Parquet construite sur les mêmes entrées, Silver Delta avec Great Expectations, Gold Delta et le chargement PostgreSQL. Il traite un snapshot borné à la fois ; cette approche convient à la démonstration locale et ne constitue pas un benchmark de passage à l'échelle.

## Démarrage

MinIO, PostgreSQL et les schémas doivent déjà être initialisés. Le flux NiFi doit exister et être valide. Démarrer Kafka et NiFi selon `docs/nifi.md`, puis utiliser quatre terminaux depuis la racine du dépôt :

```sh
make nifi-bridge
```

```sh
make structured
```

```sh
make delta-watch INTERVAL=60
```

```sh
.venv/bin/python scripts/manage_nifi_pilot.py start
```

Streamlit expose un interrupteur **Auto refresh every 30 seconds**, activé par défaut. Ce rafraîchissement relit l'API et ne déclenche pas la collecte. La date de rafraîchissement du dashboard et celle de la dernière observation sont distinctes ; les lacunes et l'indicateur de fraîcheur restent affichés.

Pour un essai borné, `make delta-watch INTERVAL=15 CYCLES=3` réalise trois tentatives de cycle. Une tentative peut réussir, échouer ou trouver les entrées inchangées ; il faut lire les résultats JSON pour distinguer ces cas. `make delta-watch ONCE=1` réalise une seule tentative et renvoie un code d'échec si elle échoue.

## Arrêt et reprise

Arrêter d'abord le groupe NiFi avec `.venv/bin/python scripts/manage_nifi_pilot.py stop`, laisser le pont traiter les réponses disponibles, puis l'arrêter avec Ctrl-C. Attendre la confirmation des derniers lots Spark avant de l'arrêter. Le worker peut terminer son cycle avant d'être arrêté. Ne pas supprimer les volumes, topics, tables ni fichiers de checkpoint.

Le worker conserve son dernier succès dans `data/checkpoints/delta-worker/state.json`. Ce fichier avance seulement après validation et chargement transactionnel. Une reprise avec des entrées inchangées et le même dernier chargement géré retourne `unchanged`. Un chargement externe, un état illisible ou de nouvelles entrées déclenchent une nouvelle livraison. Un échec intermédiaire conserve le checkpoint précédent ; les publications Delta existantes sont relues et vérifiées lors d'une nouvelle tentative.

Les entrées batch et les marqueurs de lots sont listés une fois au début de chaque cycle. Le calcul de référence et le parcours Delta réutilisent cette même liste, même si de nouveaux marqueurs apparaissent pendant le traitement. Ces marqueurs seront vus au prochain cycle. Les objets référencés doivent conserver leur caractère immuable. Les lots uniquement replay ne déclenchent pas de livraison des indicateurs métier.

Un verrou local limite le nombre de workers sur cet hôte. Le verrou consultatif PostgreSQL coordonne les écrivains Delta participants et le verrou Silver local protège la construction de référence. Ils ne fournissent pas de fencing après perte de session et ne protègent pas contre des écrivains qui les ignorent. Au retour `unchanged`, le contrôle vérifie les manifests, le dernier chargement géré et le nombre de faits, sans relire toutes les valeurs. Les modifications SQL hors des chargeurs ne sont donc pas intégralement détectées par ce contrôle rapide.

## Vérifications

Les tests hors réseau de `tests/unit/test_delta_worker.py` couvrent la frontière des entrées, la reprise après échec sans avancement du checkpoint, les lots reçus pendant un cycle, l'exclusion des déclenchements replay et un chargement externe. Les contrôles des couches Delta et du chargement restent ceux du parcours manuel documenté dans `docs/conformite-professeur.md`.

La date de publication Elexon peut être postérieure à l'instant observé. Une actualisation réussie ne garantit pas que la dernière observation respecte le seuil de fraîcheur configuré, ni que tous les créneaux de la période ont été collectés.

## Essai borné du 27 décembre 2026

NiFi a fourni trois réponses réelles de 75 messages chacune. Spark, resté actif entre les collectes, a traité les lots 5, 6 et 7. Trois cycles automatiques du worker ont réussi, puis une reprise a livré le dernier lot confirmé. L'entrepôt contenait finalement 17 831 faits et autant de clés distinctes. Chaque livraison a appliqué les neuf contrôles GX, comparé Silver à sa référence figée et vérifié les tables Gold ainsi que les faits avant commit.

Le dernier succès porte les identifiants suivants :

| Élément | Résultat |
|---|---|
| Bronze Delta | `8ec47b588e3a57a160c6f40d29abdee06eb6de507fd0b745665d374c36fa5513` |
| Silver de référence | `9d52ff0a373a9c68b98f4f2a52d2fd69da61eb29b88461dc60d9635c78441953` |
| Silver Delta | `5aff0f0597798ed67c61d48da9b32e6d2f3c3d0678d953566acf2f0dd145b5ff` |
| Silver et qualité | 17 831 lignes, zéro quarantaine, neuf contrôles GX réussis |
| Gold comparé | 8 982 heures, 379 jours, 57 semaines |
| Chargement PostgreSQL | `c6f501c4376e4fb5bea8814f92b1f5c7` |
| Reprise sans nouvelle entrée | `unchanged`, même identifiant de chargement |

Un arrêt contrôlé du pont a laissé une réponse en attente dans Kafka, traitée après reprise sur le groupe existant. L'offset confirmé est passé de 11 à 13, pour une fin du journal à 14 ; les enregistrements de contrôle transactionnel empêchent d'interpréter directement cet écart comme un nombre de messages métier. Spark a été arrêté après confirmation de son dernier lot, puis relancé sur le même checkpoint sans nouvel événement. Le test ne démontre pas la reprise de toutes les pannes au milieu d'un calcul ou d'une écriture.

Les tests documentés ont donné 74 réussites unitaires et 22 réussites de conformité. Le test Streamlit AppTest a vérifié les sept onglets et les deux modes de rafraîchissement sans exception. Les horodatages successifs dans le navigateur ont confirmé le renouvellement automatique de l'affichage.

Les traitements de collecte et le worker ont été arrêtés après cet essai. Les journaux sont dans `data/continuous-demo-2026-12-27/` et le checkpoint reste dans `data/checkpoints/delta-worker/state.json`.
