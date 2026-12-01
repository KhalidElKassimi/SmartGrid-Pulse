# 06. Voir tout le parcours batch

## Qui organise le travail ?

Cloud Composer utilise Airflow pour exécuter le DAG `load_history`. Un **DAG** est simplement la liste des tâches et leur ordre.

Airflow prévoit un passage chaque jour à **02 h UTC**. Un seul passage est actif à la fois. Une tâche peut être réessayée jusqu’à deux fois.

Ces horaires décrivent la configuration du code, pas une preuve d’exécution : lors de la dernière vérification, l’environnement Composer n’existait plus.

## Quelles sont les tâches ?

| Tâche Airflow | Travail |
| --- | --- |
| `detect_batches` | Chercher les CSV et décider quels lots sont à faire ou à reprendre. |
| `load_pending` | Traiter les lots un par un : copie, nettoyage, Staging, Silver, puis sauvegarde. |

Pour un fichier, l’enchaînement complet est :

```text
raw/batch/<fichier>.csv dans Cloud Storage
→ copie input.csv du lot dans le bucket de travail
→ job Cloud Run clean_history.py : fichiers acceptés, rejets et manifest.json
→ tables BigQuery Staging
→ requête merge_silver.sql : table BigQuery Silver
→ requête backup_silver.sql : fichiers de sauvegarde et confirmation
```

Le DAG a deux tâches Airflow, mais `load_pending` effectue plusieurs opérations successives. C’est pourquoi la table de suivi contient davantage de noms de `step` que le DAG ne contient de tâches Airflow.

**Pourquoi un par un ?** Les lots partagent les mêmes tables de travail Staging. Deux lots en même temps pourraient remplacer leurs données de travail.

Si aucun lot n’attend, Airflow peut afficher `Skipped` pour la détection. Cela ne veut pas dire que la recherche a échoué.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, filtre `pipeline_name = load_history` :

| `step` | Ce qu’il indique |
| --- | --- |
| `detect_batches` | Résultat de la recherche pour le passage Airflow. |
| `snapshot_input` | Copie du fichier d’un lot. |
| `clean_history` | Résultat du nettoyage. |
| `load_staging` | Chargement des tables de travail. |
| `merge_silver` | Écriture dans Silver. |
| `merge_job` | Suivi de Composer après le MERGE. |
| `backup_silver` | Sauvegarde des changements Silver. |

Pour la détection, `run_id` est celui du passage Airflow. Pour les étapes d’un fichier, cherche le `run_id` du lot. `status` donne le résultat et `error_message` peut expliquer une erreur, si le suivi a pu être écrit.

[Voir le DAG](../../../../batch/load_history.py) · [Retour au guide](../../README.md) · [Revenir au début](./01-detecter-les-csv-bronze.md)
