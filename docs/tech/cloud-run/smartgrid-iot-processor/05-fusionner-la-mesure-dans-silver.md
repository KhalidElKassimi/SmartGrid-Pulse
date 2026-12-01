# 05. Écrire la ligne et son prix dans Silver

## Que va-t-on écrire ?

Le service a une ligne valide pour l’Espagne à 08 h et son prix estimé : `55 €/MWh`. Il demande à BigQuery de les écrire ensemble dans `silver_smartgrid.energy_weather_clean`.

Plus précisément, [`iot/service.py`](../../../../iot/service.py) utilise deux résultats des étapes précédentes :

1. La ligne préparée, conservée sous `gs://smartgrid-pulse-v2-aya-iot/iot_prepared/date=2018-01-03/event=evt-exemple-0800/observation.json`, lui fournit le pays, l’heure et les valeurs d’énergie et de météo.
2. `gs://smartgrid-pulse-v2-aya-iot/iot_predictions/date=2018-01-03/event=evt-exemple-0800/prediction.json` lui fournit le prix calculé et la version du modèle.

Ces chemins sont ceux de notre exemple fictif. Le service utilise les objets déjà obtenus pendant son traitement et transmet leurs valeurs en paramètres à BigQuery. La requête ne lit pas elle-même les fichiers JSON ou la table Staging.

**Silver** est la zone BigQuery qui conserve les lignes contrôlées. `silver_smartgrid` est le dataset, c’est-à-dire le groupe de tables ; `energy_weather_clean` est la table. Le service envoie pour cela la requête SQL [`merge_iot_silver.sql`](../../../../iot/merge_iot_silver.sql).

La requête utilise un **MERGE** : elle cherche d’abord si une ligne actuelle existe, puis ajoute la nouvelle ligne si l’heure est libre. L’identifiant `event_id` identifie le message ; le couple `country_code` + `timestamp_utc` permet de rechercher l’heure d’un pays dans Silver.

## Que se passe-t-il si cette heure existe déjà ?

BigQuery cherche une ligne actuelle pour le **même pays et la même heure** :

| Situation | Résultat |
| --- | --- |
| Aucune ligne actuelle. | La nouvelle ligne est ajoutée. |
| La ligne présente appartient déjà au même événement. | Le service la retrouve et continue. |
| Une autre ligne occupe cette heure. | Le service rejette l’événement avec `silver_hour_conflict`. |

**Pourquoi ne pas remplacer l’autre ligne ?** Deux événements peuvent donner des valeurs différentes. Un remplacement silencieux cacherait le conflit.

Staging garde les lignes préparées par événement et heure. Silver cherche la ligne actuelle par pays et heure : ce ne sont donc pas les mêmes critères. La ligne insérée contient `is_current = TRUE` : elle est la version actuelle. `valid_from` indique quand cette version est entrée dans Silver, pas l’heure de 08 h décrite par la ligne.

Le prix est écrit dans la colonne Silver `electricity_price_eur_mwh`. Pour une ligne IoT, c’est le prix prédit. La version du modèle reste disponible dans le fichier de prédiction et dans le suivi ; elle est aussi transmise pour la sauvegarde et la publication.

## Pourquoi relire Silver après l’écriture ?

Le service relit la ligne et vérifie qu’elle appartient au bon événement. Il utilise ensuite **cette ligne relue dans BigQuery** pour la sauvegarde. Il ne sauvegarde pas simplement ce qu’il espérait écrire.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = iot_process`, `step = merge_silver` et l’`event_id` :

- `SUCCEEDED` et `metrics.silver_event_confirmed = true` : la ligne de cet événement a été confirmée dans Silver.
- `model_version` indique le modèle utilisé ; cette ligne ne renseigne pas de compteur `rows_written`.
- En cas de conflit, cherche `quality / REJECTED` et le détail `silver_hour_conflict` dans `ops_smartgrid.data_quality_rejects`.
- En cas d’erreur technique, le service tente `process_event / FAILED`.

[Voir le SQL](../../../../iot/merge_iot_silver.sql) · [Voir le service](../../../../iot/service.py) · [Retour au guide](../../README.md) · [Étape suivante](./06-sauvegarder-et-confirmer-le-traitement.md)
