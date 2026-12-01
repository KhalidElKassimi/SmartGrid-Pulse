# 04. Suivre l’entraînement dans BigQuery

## Où regarder ?

La table `ops_smartgrid.pipeline_runs` est le journal du traitement. Pour suivre un passage, filtre `pipeline_name = train_model` et le `run_id` de ce passage Airflow.

Elle se trouve dans BigQuery. `ops_smartgrid` est le **dataset**, c’est-à-dire le groupe de tables ; `pipeline_runs` est le nom de la table. Chaque ligne décrit une étape, son résultat et les informations disponibles sur cette étape.

Les étapes correspondent au trajet suivant : `check_silver` choisit les données, `spark_train` suit le job Cloud Run et son rapport, `register_model` enregistre le candidat, puis `release_model` indique la décision d’activation. Les lignes partagent le `run_id` du passage Airflow ; elles ne sont écrites que si les étapes correspondantes sont atteintes.

| `step` | Question |
| --- | --- |
| `check_silver` | Quelles données ont été choisies ? Faut-il entraîner ? |
| `spark_train` | Le job a-t-il terminé ? Où est son rapport ? |
| `register_model` | Quelle version du candidat a été enregistrée ? |
| `release_model` | Le candidat a-t-il été activé ou l’ancien modèle a-t-il été gardé ? |

Toutes les lignes ne sont pas forcément présentes. Par exemple, si la sélection est ignorée, les étapes d’entraînement ne démarrent pas.

## Que se passe-t-il lors d’une nouvelle tentative ?

Pour un même passage et un même `step`, le suivi ML met à jour la ligne existante.

Exemple : `spark_train` échoue puis réussit au deuxième essai. La ligne peut montrer le dernier état, `SUCCEEDED`. Pour voir les détails de chaque tentative, consulte les logs Airflow.

**Pourquoi regarder aussi le rapport ?** La ligne de suivi résume le résultat. Le rapport indiqué par `gcs_uri` permet de consulter les scores détaillés, notamment par mois.

## Comment voir les scores d’un entraînement ?

Le résultat du job se trouve dans la ligne `spark_train`. La colonne `metrics` contient le rapport, dont une partie qui s’appelle elle aussi `metrics` :

| Information | Où la trouver dans la colonne `metrics` ? |
| --- | --- |
| MAE et RMSE du candidat | `metrics.candidate.mae` et `metrics.candidate.rmse` |
| MAE et RMSE du prix annoncé la veille | `metrics.day_ahead.mae` et `metrics.day_ahead.rmse` |
| MAE et RMSE de l’ancien modèle, s’il existe | `metrics.active.mae` et `metrics.active.rmse` |
| Décision proposée par les scores | `approved` |
| Résultats par mois | `monthly_metrics` |

**Pourquoi comparer ces scores ?** Ils montrent si le candidat fait moins d’erreurs que les références. Pour savoir s’il a ensuite été activé, il faut aussi lire la décision de `release_model`.

Par exemple, pour lire les résultats des entraînements réussis, remplace `<PROJET>` par ton projet BigQuery :

```sql
SELECT
  run_id,
  finished_at,
  gcs_uri AS rapport,
  JSON_VALUE(metrics, '$.algorithm') AS modele,
  JSON_VALUE(metrics, '$.metrics.candidate.mae') AS candidat_mae,
  JSON_VALUE(metrics, '$.metrics.candidate.rmse') AS candidat_rmse,
  JSON_VALUE(metrics, '$.metrics.day_ahead.mae') AS prix_annonce_mae,
  JSON_VALUE(metrics, '$.metrics.day_ahead.rmse') AS prix_annonce_rmse,
  JSON_VALUE(metrics, '$.metrics.active.mae') AS ancien_modele_mae,
  JSON_VALUE(metrics, '$.metrics.active.rmse') AS ancien_modele_rmse,
  JSON_VALUE(metrics, '$.approved') AS candidat_approuve
FROM `<PROJET>.ops_smartgrid.pipeline_runs`
WHERE pipeline_name = 'train_model'
  AND step = 'spark_train'
  AND status = 'SUCCEEDED'
ORDER BY finished_at DESC;
```

Les scores sont en `€/MWh`. Les cases de l’ancien modèle sont vides s’il n’y avait pas encore de modèle actif. Le rapport dans `rapport` donne aussi les scores par mois. [Voir les résultats réels et leur explication](./02-lancer-et-suivre-le-job-ml.md)

## Que regarder dans la table de suivi ?

Cette fiche explique la lecture du suivi : elle ne crée pas de `step` supplémentaire. Les valeurs utiles sont :

- `status` : succès, échec ou étape ignorée selon le cas ;
- `snapshot_at` : instant des versions Silver utilisées ;
- `rows_read` : nombre de lignes d’apprentissage et de validation quand le rapport est disponible ;
- `model_version` : version du candidat ; `metrics.decision` : décision prise ;
- `gcs_uri` : adresse du fichier utile ; `error_message` : erreur éventuelle.

Certaines cases sont vides tant que l’information n’est pas connue. Si le suivi lui-même échoue, consulte les logs Airflow.

[Voir le SQL du suivi](../../../../ml/training_monitoring.sql) · [Retour au guide](../../README.md) · [Revenir au début de l’entraînement](./01-choisir-le-snapshot-silver.md)
