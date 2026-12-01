# 06. Sauvegarder la ligne Silver et terminer

## 1. Faire une copie de la ligne Silver

À l’étape précédente, la requête [`iot/merge_iot_silver.sql`](../../../../iot/merge_iot_silver.sql) a ajouté ou retrouvé la ligne dans `silver_smartgrid.energy_weather_clean`, puis l’a relue et renvoyée au service. Le service vérifie que cette ligne appartient au bon `event_id` et à la bonne source.

Il utilise ensuite le résultat renvoyé par BigQuery pour écrire `observation.ndjson` dans Cloud Storage. **NDJSON** est un format texte : chaque ligne du fichier est un objet JSON. Ici, la copie contient la ligne Silver et son prix estimé de `55 €/MWh`.

Il écrit aussi `manifest.json` : ce petit fichier donne l’adresse de la copie, l’instant de sauvegarde et la version du modèle.

Pour notre ligne fictive, les deux fichiers sont ici :

```text
gs://smartgrid-pulse-v2-aya-iot/silver/iot/date=2018-01-03/event=evt-exemple-0800/observation.ndjson
gs://smartgrid-pulse-v2-aya-iot/silver/iot/date=2018-01-03/event=evt-exemple-0800/manifest.json
```

Le manifeste contient notamment `event_id`, `row_count`, `backup_uri`, `snapshot_at` et `model_version`. `snapshot_at` est l’instant inscrit dans le manifeste de sauvegarde ; il ne remplace pas l’heure 08 h de la ligne.

Dans le manifeste, `backup_uri` pointe vers `observation.ndjson` et `row_count` vaut `1` pour cet événement. Le service place ensuite l’adresse du manifeste dans `gcs_uri` de la ligne de suivi `backup_silver / SUCCEEDED`.

**Pourquoi garder les deux ?** Le premier fichier contient la ligne ; le second explique quelle ligne a été sauvegardée et où la retrouver.

## 2. Confirmer la sauvegarde

Une fois la copie et le manifeste prêts, le service écrit `backup_silver / SUCCEEDED` dans la table de suivi.

Gold cherche cette confirmation avant de publier la ligne. **Attention :** Gold lit ensuite les valeurs dans Silver, pas dans le fichier de sauvegarde. La confirmation dit que la copie existe ; Silver fournit les valeurs.

Le service peut demander directement un passage Gold si cette option est configurée. Sinon, le DAG Gold peut trouver la confirmation lors d’un passage ultérieur. Il faut toutefois que Composer soit disponible : lors de la dernière vérification, son environnement n’existait plus.

## 3. Marquer le message terminé

Pour une ligne traitée jusqu’au bout, le service écrit `done.json` dans `gs://smartgrid-pulse-v2-aya-iot/iot_state/evt-exemple-0800/done.json`, puis répond à Pub/Sub. Si la ligne est rejetée, le service enregistre le rejet et répond aussi, sans écrire ce fichier de fin :

- `204` : le traitement est terminé ou le rejet a bien été enregistré ;
- `503` : une erreur technique empêche de terminer ; Pub/Sub peut réessayer.

**Pourquoi ne pas répondre dès l’écriture dans Silver ?** La copie et sa confirmation pourraient encore manquer. Une nouvelle livraison doit pouvoir reprendre ces étapes.

Un code `204` signifie que le service a bien pris en charge le message, y compris si un rejet a été enregistré. Il ne garantit pas que Gold a déjà publié la ligne.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = iot_process` et l’`event_id` :

- `step = backup_silver`, `status = SUCCEEDED` : la copie est confirmée. `backup_status = SUCCEEDED`, `rows_written = 1`, `snapshot_at`, `model_version` et `gcs_uri` vers le manifeste donnent les détails.
- `step = trigger_gold` : `SKIPPED` si l’appel direct n’est pas configuré. Sinon, `SUCCEEDED` signifie que la demande a été acceptée ou qu’un passage portant le même identifiant existe déjà.
- En cas d’erreur technique, le service tente `process_event / FAILED` avec `error_message`.

Pour savoir si Gold a réellement publié, cherche aussi `pipeline_name = publish_gold`, `step = publish_backup`, `status = SUCCEEDED`. L’acceptation d’une demande Gold ne prouve pas sa publication.

[Voir le service](../../../../iot/service.py) · [Retour au guide](../../README.md) · [Suite : Gold](../../composer/publish_gold/01-selectionner-les-sauvegardes-confirmees.md)
