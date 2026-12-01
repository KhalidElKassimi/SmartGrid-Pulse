# 05. Sauvegarder les changements de Silver

## Pourquoi faire une sauvegarde ?

Les mesures sont maintenant dans BigQuery Silver. Composer demande aussi à BigQuery de copier les lignes qui ont changé dans Cloud Storage. Cette copie sert de sauvegarde.

Le code [`batch/load_history.py`](../../../../batch/load_history.py) lance la requête [`batch/backup_silver.sql`](../../../../batch/backup_silver.sql). La requête retrouve les lignes dans `silver_smartgrid.energy_weather_clean` à partir de la confirmation du MERGE et des clés présentes dans Staging. Elle exporte les versions concernées en fichiers Parquet dans le bucket de travail.

## Exemple : une correction

Pour la mesure de 08 h, le lot a remplacé `25 000 MW` par `25 200 MW` :

| Ligne dans Silver | Ce que contient la sauvegarde |
| --- | --- |
| L’ancienne version `25 000 MW`, maintenant terminée. | Une ligne. |
| La nouvelle version `25 200 MW`. | Une ligne. |

Une nouvelle version a donc été ajoutée, mais **deux lignes** sont exportées. **Pourquoi deux ?** La sauvegarde montre à la fois la version fermée et la version ouverte.

Les fichiers sont rangés par date de mesure. Un petit fichier `manifest.json` indique notamment le lot, l’instant du MERGE et les nombres de lignes changées et exportées. Si le lot ne change rien, le manifeste indique zéro ligne.

La sauvegarde se trouve dans le bucket de travail, à une adresse de cette forme :

```text
gs://smartgrid-pulse-v2-aya-batch-work/silver/batch/run=<RUN_ID>/attempt=<IDENTIFIANT>/manifest.json
```

Les éléments entre `<...>` changent selon le lot et la tentative. Le **manifeste** est le fichier de bilan ; les fichiers exportés se trouvent dans des sous-dossiers `date=<DATE>/part-*.parquet` du même dossier de sauvegarde. Dans la table de suivi, `gcs_uri` donne l’adresse du dossier réellement utilisé.

Composer vérifie le nombre de lignes exportées, écrit le manifeste, puis seulement la confirmation `backup_silver / SUCCEEDED`. Gold utilise cette confirmation pour sélectionner le lot ; il relira les valeurs dans Silver, pas dans les fichiers Parquet de sauvegarde.

## Quand le lot est-il confirmé ?

Après l’export et l’écriture du manifeste, Composer inscrit `backup_silver / SUCCEEDED` dans la table de suivi.

**Pourquoi attendre la fin ?** Gold et l’entraînement utilisent cette confirmation pour reconnaître les lots dont la sauvegarde est prête.

Si la sauvegarde échoue après le MERGE, l’écriture Silver reste confirmée : un nouvel essai peut reprendre la sauvegarde sans refaire le MERGE.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = load_history`, le `run_id` du lot et `step = backup_silver` :

- `status = SUCCEEDED` et `backup_status = SUCCEEDED` : la sauvegarde est confirmée.
- `gcs_uri` : le dossier de sauvegarde ; `snapshot_at` : l’instant du MERGE.
- `rows_written` : le nombre de lignes exportées. Dans l’exemple : `2`.
- Les autres compteurs et `metrics` rappellent le bilan du nettoyage et du lot.
- Si l’étape échoue, Composer tente d’écrire `FAILED` et `error_message`.

[Voir Composer](../../../../batch/load_history.py) · [Voir la requête d’export](../../../../batch/backup_silver.sql) · [Comprendre ce que Gold fait ensuite](../publish_gold/01-selectionner-les-sauvegardes-confirmees.md) · [Voir tout le parcours batch](./06-dag-load-history.md) · [Retour au guide](../../README.md)
