# 03. Mettre la ligne IoT dans Staging

## Que fait le service ?

À l’étape précédente, le service a préparé la ligne `evt-exemple-0800` et l’a conservée dans ce fichier Cloud Storage :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_prepared/date=2018-01-03/event=evt-exemple-0800/observation.json
```

Le service [`iot/service.py`](../../../../iot/service.py) dispose de cette ligne préparée dans son programme. Il envoie ses valeurs et une requête **SQL** à BigQuery : SQL est le langage utilisé ici pour lire et écrire dans les tables. La requête est définie dans le fichier du dépôt [`iot/prepare_event.sql`](../../../../iot/prepare_event.sql).

BigQuery écrit la ligne dans `staging_smartgrid.iot_observations_clean`. Une **table** ressemble à une feuille avec des lignes et des colonnes. `staging_smartgrid` est le groupe de tables, appelé **dataset**, et `iot_observations_clean` est le nom de la table.

**Staging** est une zone de travail : la ligne a été contrôlée, mais elle n’est pas encore la ligne finale dans Silver.

Le prix estimé n’est pas encore calculé. **Pourquoi ne pas écrire tout de suite dans Silver ?** La ligne finale doit aussi contenir ce prix.

Par exemple, la ligne de Staging contient `event_id`, `timestamp_utc`, `country_code` et les colonnes d’électricité et de météo. `prepared_at` indique quand le service a préparé cette ligne. Ce n’est pas le prix prédit : il sera calculé à l’étape suivante.

Le service ne transmet pas à BigQuery le chemin du fichier comme s’il s’agissait d’un chargement de fichier. Il transmet les valeurs de la ligne à la requête, qui les écrit dans la table.

## Et si le message est livré deux fois ?

La requête utilise un **MERGE** : elle cherche la ligne par `event_id` et par heure. Si elle n’existe pas, elle l’ajoute. Si elle existe déjà, elle ne crée pas une deuxième ligne de préparation.

Exemple : si `evt-exemple-0800` à 08 h est déjà dans Staging, le même message livré à nouveau retrouve cette ligne. **Pourquoi ?** Une nouvelle tentative ne doit pas ajouter la même ligne une deuxième fois.

Le service donne aussi un identifiant stable au travail BigQuery. Si la réponse se perd, il peut retrouver le résultat d’un travail déjà terminé lors d’une reprise.

**Pourquoi garder cette étape ?** Elle montre que la ligne a été contrôlée et préparée, même si le calcul du prix échoue plus tard.

Une fois la requête terminée, le service continue avec la même ligne préparée pour estimer le prix. Il ne relit pas la ligne depuis la table Staging pour faire cette prédiction.

## Que regarder dans la table de suivi ?

Après l’écriture dans Staging, le service inscrit dans `ops_smartgrid.pipeline_runs` :

- `pipeline_name = iot_process`, `step = stage_observation`, `status = SUCCEEDED` ;
- `run_id` pour la livraison, `event_id` pour la ligne ;
- `gcs_uri` vers le JSON préparé.

Cela ne confirme ni le prix ni Silver. En cas d’erreur technique, le service tente `process_event / FAILED` avec `error_message`.

[Voir le SQL](../../../../iot/prepare_event.sql) · [Voir le service](../../../../iot/service.py) · [Retour au guide](../../README.md) · [Étape suivante](./04-estimer-le-prix-de-h.md)
