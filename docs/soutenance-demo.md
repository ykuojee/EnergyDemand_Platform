# Déroulé de démonstration pour la soutenance

La démonstration complète le support de présentation par des observations réelles. Prévoir environ huit minutes, puis du temps pour les questions. Les durées ci-dessous sont des repères de présentation, pas des mesures de performance du pipeline.

## Préparation avant la séance

Démarrer les services et ouvrir Streamlit, Grafana et l'expérience MLflow documentée. Vérifier les ports, le réseau et la disponibilité d'Elexon avant la séance. Le redémarrage des interfaces et celui des traitements de collecte sont distincts. Les commandes sont décrites dans `docs/demonstration.md` et `docs/continuous-delivery.md`.

Faire une répétition du scénario avant la soutenance. Conserver les checkpoints et ne pas réinitialiser les volumes. Les journaux et `STATUS.md` permettent de présenter les essais même si la connexion externe ne répond pas au moment de la séance ; annoncer clairement si la collecte montrée est celle d'un essai antérieur.

## Sofia présente le besoin et la source

Expliquer le besoin d'anticiper les variations de charge électrique en Grande-Bretagne. Montrer l'URL publique Elexon et une réponse réellement collectée. Relier `startTime`, `publishTime` et `quantity` à la date observée, à la publication et à la puissance en MW. Préciser que la collecte périodique par API est du polling. Cette partie correspond au cadrage et à la collecte batch des phases 0 et 1.

## Aymane présente le parcours et les indicateurs

Montrer le schéma Lambda, les deux chemins de collecte et les couches Bronze, Silver et Gold. Pour une collecte exécutée pendant la démonstration, suivre les sorties du pont, les lots confirmés par Spark et le résultat JSON du worker Delta. Un succès doit inclure les contrôles GX, les agrégats comparés et le chargement PostgreSQL. Les messages Kafka se recouvrent ; leur nombre ne représente pas des observations distinctes.

Dans Streamlit, présenter la dernière mesure et son horodatage, le pic et la couverture de la période sélectionnée. Montrer le cube et expliquer une exploration par année, mois et heure. L'option de rafraîchissement ne déclenche pas la collecte. Conserver l'indicateur de fraîcheur et les trous dans les graphiques, car ils expliquent ce que les données permettent réellement de conclure. Cette partie correspond aux phases 2, 3 et 5.

## Niema présente la prévision et la reproductibilité

Montrer l'expérience MLflow multi-saisons documentée et le découpage temporel du backtest. Expliquer les variables historiques et calendaires ainsi que la comparaison à la baseline. Sur la validation globale documentée, la baseline obtient une MAE de 3 033,84 MW, la régression 3 038,33 MW et la forêt 3 079,85 MW. La régression est choisie parmi les candidats MLlib ; aucun modèle n'est promu dans le dashboard.

Présenter ensuite les preuves de l'installation isolée : `data/clean-installs/energy-clean-20261227-verify3/results.json`. Montrer le stockage initial vide, les 173 faits chargés, la relance `unchanged` et le contrôle de conservation après redémarrage. Ces 173 faits appartiennent au projet de test, distinct de l'entrepôt principal. Cette partie correspond aux phases 4 et 6.

## Conclusion commune

Relier les résultats au besoin initial : disposer d'un historique traçable, explorer les variations de demande et comparer une estimation à une méthode de référence. Distinguer les essais réussis de ce qui reste à valider, notamment l'exploitation prolongée et les composants non inclus dans le test d'installation isolée.
