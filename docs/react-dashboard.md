# Interface React de la plateforme

Depuis le 31 décembre 2026, l'interface principale est **Gridline**, une application React et TypeScript, disponible sur <http://127.0.0.1:18502/>. Elle remplace Streamlit dans le service Compose `dashboard`. Les données, traitements, modèles et l'API FastAPI existants sont conservés.

## Parcours utilisateur

| Vue | Usage et interactions |
| --- | --- |
| Overview | Dernière demande, moyenne, pic, couverture, courbe avec info-bulles et zoom, profil horaire et heatmap sélectionnable. |
| Forecasting | Estimations publiées, créneaux manquants, origine, profil du modèle, export CSV, scores prospectifs et diagnostic des entrées. |
| Demand analytics | Périodes 7 jours, 30 jours ou 1 an, dates personnalisées, graphiques et exploration paginée des observations. |
| Decision cube | Treize niveaux temporels ; filtres compatibles avec le niveau choisi ; graphique, mesures et tableau paginé exportable. |
| Data quality | Couverture des 31 dernières journées londoniennes, faits et clés distinctes, historique des traitements. |
| Platform monitoring | Sondes récentes, états absents ou périmés indiqués inconnus, parcours des composants et journal des exécutions. |
| Data catalog | Recherche, filtre par couche, description des ressources, dictionnaire des champs et lignage déclaré. |

Les rubriques possèdent des liens directs, par exemple `/#/forecasting` et `/#/cube`. Le rafraîchissement automatique est activé toutes les 30 secondes et peut être suspendu. Le bouton Refresh relit les ressources actives ; il ne lance ni collecte, ni entraînement, ni inférence.

Les dates historiques correspondent aux journées Europe/London, bornes inclusives dans le formulaire. Elles sont converties en un intervalle UTC semi-ouvert avant l'appel API : les journées de changement d'heure ont bien 46 ou 50 demi-heures. Les prévisions utilisent les 48 prochaines demi-heures UTC de leur émission et ne sont pas filtrées par la période historique.

Les trous de données sont réindexés avec `null` et restent des ruptures dans les courbes. Les moyennes, pics, profils et estimations d'énergie utilisent les observations présentes. Une valeur inconnue est affichée comme indisponible, jamais comme une erreur nulle. Les graphiques de prévision et leurs exportations restent explicitement expérimentaux.

## Choix techniques

React 19 et TypeScript séparent les pages, composants, contrats de données et fonctions calendaires. Recharts fournit les courbes, barres et contrôles de zoom. TanStack Query gère le cache, l'annulation des requêtes et le renouvellement des données. Les pages sont chargées à la demande pour limiter le JavaScript initial. Les dépendances exactes sont consignées dans `frontend/package-lock.json`.

Le navigateur interroge `/api/v1` sur sa propre origine. En développement, Vite relaie ce chemin vers FastAPI. Dans Docker, Nginx assure ce relais et sert les fichiers compilés. Il n'est donc pas nécessaire d'ouvrir CORS ni d'intégrer un mot de passe de base ou de Grafana au client. Les données métier passent par le compte lecteur FastAPI existant. Deux routes supplémentaires en lecture seule exposent les sondes et les comptes réels : `/api/v1/services/status` et `/api/v1/platform/summary`.

L'image finale Nginx fonctionne avec l'utilisateur 101 sur le port interne 8080. Les images Node et Nginx sont épinglées par digest et la construction locale a été vérifiée en `linux/arm64`. Les réponses API ne sont pas mises en cache HTTP ; les assets nommés par empreinte peuvent être conservés. Aucun jeu de données d'exemple n'est livré dans le bundle métier.

La sonde `/healthz` vérifie uniquement le serveur web React. Elle ne remplace pas les contrôles de PostgreSQL, de l'API ou du parcours des données. Les sondes Kafka et NiFi restent des tests de port ; Spark conserve un état inconnu tant qu'une sonde de processus fiable n'est pas configurée.

## Développement et validation

Utiliser Node 24, indiqué dans `frontend/.nvmrc` :

```sh
cd frontend
npm ci
npm run dev
npm test
npm run build
npm run format:check
```

Le serveur de développement écoute seulement sur `127.0.0.1:18504`. FastAPI doit être disponible sur le port 18081 ; `ENERGY_API_PROXY` permet de changer cette destination. Les tests utilisent des fixtures synthétiques hors réseau, jamais insérées dans l'entrepôt.

Depuis la racine du dépôt, le déploiement local utilise :

```sh
docker compose --profile core --profile dashboard up -d --build --wait api dashboard
.venv/bin/python scripts/verify_react_dashboard.py
```

`ENERGY_DASHBOARD_PORT` configure le port public de React et `ENERGY_FRONTEND_IMAGE` le nom de son image. L'API conserve son image Python distincte, nommée par `ENERGY_DASHBOARD_IMAGE` pour compatibilité avec les configurations précédentes. Les liens vers Grafana, Airflow, MLflow et les docs API utilisent les ports locaux documentés.

Le script de vérification contrôle le shell, les fichiers JavaScript, les en-têtes, les routes du proxy et les comptes réels. Il ne remplace pas les contrôles d'interaction dans le navigateur. Le scénario d'installation isolée a été adapté au shell React et à son proxy, mais n'a pas été relancé à la demande du propriétaire ; l'essai d'installation du 27 décembre reste une preuve de la version de cette date.

## Ancienne interface

Le code Streamlit est conservé dans `dashboard/`. Pour le consulter en parallèle :

```sh
docker compose --profile core --profile dashboard --profile legacy-dashboard up -d --wait dashboard-legacy
```

Il écoute alors sur <http://127.0.0.1:18503/> et utilise la même API en lecture seule. Il n'est pas démarré par défaut. Les anciennes captures et leurs résultats restent des preuves datées, pas des captures de React.

Références techniques : [Vite](https://vite.dev/guide/), [proxy de développement](https://vite.dev/config/server-options), [Recharts](https://recharts.github.io/en-US/api/), [gestion des ruptures](https://recharts.github.io/en-US/examples/AreaChartConnectNulls/).
