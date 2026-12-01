# 04. Enregistrer les fichiers et le rapport

## Quels fichiers le job garde-t-il ?

Après l’entraînement, le job écrit dans Cloud Storage :

| Fichier ou dossier | À quoi sert-il ? |
| --- | --- |
| `ml_features` | Les variables préparées à partir des mesures. |
| `lightgbm_model/residual.txt` et `direct.txt` | Les deux modèles au format LightGBM. |
| `predictor/price_model.json` | Le modèle que le service IoT pourra utiliser pour calculer un prix. |
| `report.json` | Le bilan : données utilisées, scores, décision proposée et adresses des fichiers. |

Ces fichiers restent disponibles après l’arrêt du job Cloud Run.

Ils sont stockés dans Cloud Storage. Pour le projet configuré, le rapport d’un essai se trouve sous une adresse de cette forme :

```text
gs://smartgrid-pulse-v2-aya-ml/ml_training/date=<DATE>/run=<TRIAL_ID>/report.json
```

`<DATE>` et `<TRIAL_ID>` dépendent de l’essai. `gs://` indique une adresse Cloud Storage et `smartgrid-pulse-v2-aya-ml` est le bucket, c’est-à-dire l’espace où sont gardés ces fichiers. Dans la table de suivi, `gcs_uri` donne l’adresse du rapport réellement utilisé.

Dans le dossier de l’essai, les fichiers de modèle sont rangés sous `attempt=<EXECUTION>/lightgbm_model/` et `attempt=<EXECUTION>/predictor/price_model.json`. Les variables sont dans `ml_features/date=<DATE>/attempt=<EXECUTION>/`. Le rapport, lui, reste à la racine `run=<TRIAL_ID>/report.json` et contient les adresses exactes dans `lightgbm_model_uri`, `predictor_uri` et `features_uri`.

L’ordre est important : le job envoie d’abord les variables et les fichiers du modèle, puis écrit le rapport. Composer lit ensuite le rapport pour connaître ces emplacements et enregistrer le candidat.

## Pourquoi écrire le rapport en dernier ?

Composer attend le rapport pour continuer. Si l’envoi des fichiers s’arrête au milieu, le rapport complet ne doit pas annoncer que tout est prêt.

Si le rapport a déjà été écrit mais qu’Airflow a perdu la réponse, une nouvelle tentative peut le retrouver. Le premier rapport complet sert de référence pour l’essai.

Dans le rapport :

- `snapshot_at` indique l’instant choisi dans Silver ;
- `training_rows` et `validation_rows` indiquent les volumes ;
- `metrics` et `monthly_metrics` donnent les scores ;
- `approved` dit si le candidat passe les comparaisons.

**Attention :** `approved = true` ne veut pas encore dire que l’IoT utilise le modèle. Composer doit encore l’enregistrer et l’activer.

## Que regarder dans la table de suivi ?

Le job n’écrit pas de ligne BigQuery séparée pour les fichiers. Composer écrit ensuite dans `ops_smartgrid.pipeline_runs` : `pipeline_name = train_model`, `step = spark_train`, avec le `run_id` Airflow.

En cas de succès, `gcs_uri` pointe vers le rapport, `snapshot_at` et `rows_read` décrivent les données, et `metrics` reprend notamment les adresses et les scores. En cas d’échec, Composer tente `FAILED` avec `error_message`. Pour l’activation, cherche `release_model`.

[Voir le job](../../../../ml/train_price.py) · [Retour au guide](../../README.md) · [Suite chez Composer](../../composer/train_model/03-enregistrer-et-activer-un-modele.md)
