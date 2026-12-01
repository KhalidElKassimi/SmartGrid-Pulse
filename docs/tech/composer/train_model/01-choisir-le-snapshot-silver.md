# 01. Choisir les données pour entraîner le modèle

## Le but

Le modèle apprend à estimer un prix d’électricité. Avant de l’entraîner, Composer doit choisir quelles versions des données Silver utiliser.

Composer utilise Airflow pour organiser les tâches ; BigQuery stocke la table Silver et permet de la lire. Silver garde l’historique des corrections d’une même ligne. Le **snapshot**, ou instant choisi, sert à indiquer quelle version de chaque ligne relire.

Le code du DAG est [`ml/train_model.py`](../../../../ml/train_model.py). Pour choisir cet instant, il envoie la requête [`ml/silver_snapshot.sql`](../../../../ml/silver_snapshot.sql) à BigQuery. Cette requête lit d’abord le suivi `ops_smartgrid.pipeline_runs` : elle ne lance pas encore l’entraînement et ne lit pas les fichiers de sauvegarde.

## Quel lot choisir ?

Composer cherche le dernier lot historique qui :

1. a réellement ajouté ou modifié des lignes dans Silver ;
2. a une sauvegarde confirmée dans Cloud Storage.

Exemple : `batch-B` a modifié Silver à **02 h 05** et sa sauvegarde est terminée. Un autre lot a modifié Silver à 02 h 10, mais sa sauvegarde n’est pas encore confirmée. Composer choisit **02 h 05**.

**Pourquoi attendre la sauvegarde ?** Elle confirme que le traitement du lot a atteint une étape terminée et traçable.

## À quoi sert l’heure choisie ?

Cette heure s’appelle `snapshot_at`. Elle indique au job : « Lis les versions des lignes qui étaient valides à cet instant. »

Par exemple, une mesure de 2017 vaut `25 000 MW` avant une correction à 02 h 05, puis `25 200 MW` à partir de cette correction. Avec `snapshot_at = 02 h 05`, le job utilise `25 200 MW`.

**Pourquoi fixer cette heure ?** Si une autre correction arrive ensuite, une reprise du même essai continue à lire les versions choisies.

Composer combine cet instant avec la version du code pour identifier l’essai. S’il a déjà évalué les mêmes données avec le même code, il peut éviter de refaire le même travail. Il garde les entrées de l’essai dans un fichier pour les reprises.

L’identifiant de cet essai s’appelle `trial_id`. Ce n’est pas le `run_id` Airflow : l’un identifie les données et le code essayés, l’autre identifie le passage du DAG, c’est-à-dire la suite de tâches.

Composer conserve les paramètres de l’essai dans `gs://smartgrid-pulse-v2-aya-ml/ml_training/inputs/<TRIAL_ID>.json`. Ce fichier contient notamment `snapshot_at`, les chemins de sortie et l’adresse du modèle actif à comparer, s’il existe. **Pourquoi le conserver ?** Une reprise du même essai peut retrouver les mêmes entrées et chemins.

Après une première évaluation, les passages automatiques font ce contrôle le premier jour du mois ; un lancement manuel peut le faire un autre jour.

Ce calendrier décrit le code. Lors de la dernière vérification, l’environnement Composer n’existait plus ; le calendrier n’est pas une preuve d’exécution actuelle.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = train_model` et `step = check_silver` :

| `status` et `metrics.decision` | Signification |
| --- | --- |
| `SUCCEEDED`, `TRAIN_CANDIDATE` | Un essai est préparé. `snapshot_at` et `metrics.trial_id` l’identifient. |
| `SKIPPED`, `WAITING_FOR_SILVER_BACKUP` | Aucun lot modifié et sauvegardé n’est prêt. |
| `SKIPPED`, `SILVER_AND_CODE_UNCHANGED` | Les mêmes données et le même code ont déjà été évalués. |
| `FAILED` | Une erreur est survenue ; regarde `error_message` si le suivi a pu être écrit. |

Un passage planifié hors période peut être ignoré avant l’écriture de cette ligne.

[Voir la recherche SQL](../../../../ml/silver_snapshot.sql) · [Voir Composer](../../../../ml/train_model.py) · [Retour au guide](../../README.md) · [Étape suivante](./02-lancer-et-suivre-le-job-ml.md)
