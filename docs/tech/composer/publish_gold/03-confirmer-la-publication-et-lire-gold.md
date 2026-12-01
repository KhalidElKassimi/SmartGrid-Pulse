# 03. Confirmer la publication dans Gold

## À quoi sert cette étape ?

Elle répond à deux questions :

1. Gold a-t-il pris en compte une sauvegarde précise ?
2. Comment le rapport peut-il lire les mesures et leurs descriptions ensemble ?

## 1. Gold garde une preuve

Après avoir préparé les tables Gold, BigQuery écrit une ligne de suivi : `publish_backup / SUCCEEDED`.

Par exemple, pour `batch-B`, le `run_id` de cette ligne est `batch__batch-B`.

**Pourquoi garder cette ligne ?** Au prochain passage, Gold peut voir que ce lot a déjà été pris en compte. Il n’a pas besoin de recommencer.

BigQuery valide les changements Gold et cette ligne ensemble. Si la validation échoue, ils ne sont pas confirmés séparément. Cela évite de dire « terminé » alors que les données ne sont pas prêtes.

Cette validation commune s’appelle une **transaction** : soit les modifications et leurs confirmations sont validées ensemble, soit elles ne le sont pas. Le reçu parle d’une sauvegarde précise ; le bilan global du passage est une autre ligne, `publish`.

Par exemple, une confirmation Silver pour l’événement `evt-exemple-0800` conduit, si la publication réussit, à un reçu Gold dont le `run_id` vaut `iot__evt-exemple-0800`. Ce reçu est une ligne de la table de suivi `ops_smartgrid.pipeline_runs`, pas un fichier JSON dans Cloud Storage.

## 2. Le rapport lit une vue

Une **vue** est une requête enregistrée. Elle présente ensemble des données qui sont rangées dans plusieurs tables.

Ici, `gold_smartgrid.vw_demand_weather` rassemble par exemple la charge, le prix et la température. Looker Studio peut lire cette vue pour construire un graphique. Il lit des données présentées par BigQuery ; le graphique n’est pas lui-même la table Gold.

La définition de la vue est dans [`gold/demand_weather.sql`](../../../../gold/demand_weather.sql). Elle part de `Fact_Energy_KPI` et utilise des jointures — des liens entre tables — pour retrouver les descriptions dans les dimensions. Par exemple, elle relie `temperature_mean_id` à `Dim_Temperature.temperature_id` pour afficher la température et son libellé.

**Pourquoi une vue ?** Le rapport n’a pas besoin de refaire lui-même les liens entre la table des mesures et les tables de description.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = publish_gold` :

| `step` | Ce que cela veut dire |
| --- | --- |
| `publish_backup` | Le résultat pour une sauvegarde précise. `SUCCEEDED` signifie qu’elle a été prise en compte. |
| `publish` | Le bilan du passage Airflow. `SUCCEEDED` signifie qu’il y avait des sauvegardes à traiter ; `SKIPPED` signifie qu’il n’y en avait pas. |

La ligne `publish` indique notamment le nombre de lignes Silver lues (`rows_read`) et de lignes de faits modifiées (`rows_written`). En cas d’erreur, le programme essaie d’inscrire `FAILED` et `error_message`. La lecture de la vue ne crée pas de ligne de suivi spécifique ici.

[Voir le SQL de publication](../../../../gold/publish_gold.sql) · [Voir la vue](../../../../gold/demand_weather.sql) · [Retour au guide](../../README.md) · [Étape suivante](./04-dag-publish-gold.md)
