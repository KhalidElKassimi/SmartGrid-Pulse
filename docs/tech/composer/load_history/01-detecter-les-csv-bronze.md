# 01. Trouver les fichiers à traiter

## Qui cherche les fichiers ?

Cloud Composer héberge **Airflow**, le programme qui organise et lance les tâches. Le code prévoit chaque jour une recherche de fichiers CSV dans le dossier `raw/batch/` de Cloud Storage. Un **CSV** est un fichier texte contenant des colonnes et plusieurs lignes ; chaque ligne décrit ici une heure pour un pays.

Cloud Storage garde les fichiers dans des **buckets**, qui sont des espaces de stockage. Le dossier `raw/batch/` est dans le bucket source configuré pour le projet.

Dans la configuration de ce projet, Composer recherche les objets dont le nom se termine par `.csv` sous :

```text
gs://smartgrid-pulse-v2-aya-raw-bronze/raw/batch/
```

Le programme qui effectue cette recherche est [`batch/load_history.py`](../../../../batch/load_history.py). Il ne lit pas encore les lignes des CSV : il liste d’abord les fichiers disponibles et leurs informations Cloud Storage, puis consulte `ops_smartgrid.pipeline_runs` dans BigQuery pour savoir lesquels ont déjà été commencés ou terminés.

Le fonctionnement ci-dessous est celui prévu par le code. À la dernière vérification, l’environnement Composer n’existait plus : il faut le rétablir pour retrouver les lancements automatiques.

Le dossier où arrivent les fichiers s’appelle **Bronze**. À ce stade, le contenu n’a pas encore été nettoyé.

## Comment reconnaître un fichier ?

Composer regarde deux informations :

1. Son **chemin**, par exemple `raw/batch/b.csv`.
2. Sa **génération**, c’est-à-dire le numéro donné par Cloud Storage à cette version du fichier.

**Pourquoi les deux ?** Si quelqu’un remplace `b.csv`, le nom reste le même, mais la génération change. Composer peut donc distinguer l’ancien fichier du nouveau.

À partir du chemin et de la génération, le code calcule un identifiant de lot. Un **lot** correspond ici au traitement d’une version d’un fichier. Les noms `batch-A`, `batch-B` et `batch-C` ci-dessous sont des exemples simplifiés.

Cet identifiant devient le `run_id` utilisé pour suivre les étapes du fichier. Ce n’est pas le nom du CSV : deux générations de `b.csv` donnent deux identifiants de lot différents.

## Exemple : trois fichiers

| Fichier | Ce que le suivi indique | Ce que fait Composer |
| --- | --- | --- |
| `a.csv` | Le lot `batch-A` a déjà été sauvegardé. | Il ne le refait pas. |
| `b.csv` | Le lot `batch-B` a été copié, mais sa sauvegarde finale manque. | Il le reprend. |
| `c.csv` | Aucun traitement connu. | Il démarre le lot `batch-C`. |

Composer reprend d’abord les lots interrompus, puis traite les nouveaux. **Pourquoi ?** Cela permet de terminer un travail commencé avant de passer aux nouveaux fichiers.

La liste obtenue est transmise à la tâche Airflow `load_pending`. Pour `b.csv`, celle-ci commence par copier la génération retenue ; le nettoyage ne démarre qu’après cette copie. L’[étape suivante](./02-figer-le-fichier-bronze.md) explique où elle est rangée.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche :

- `pipeline_name = load_history` et `step = detect_batches`.
- `status = SUCCEEDED` : la recherche a réussi, même si aucun fichier ne reste à traiter.
- `metrics.files_found` : fichiers trouvés ; `files_pending` : lots à traiter ; `files_resumed` : lots à reprendre.
- `status = FAILED` et `error_message` : la recherche a échoué.

Le `run_id` de cette ligne est celui du passage Airflow. Pour suivre un fichier ensuite, utilise son identifiant de lot `batch-…`.

[Voir le code](../../../../batch/load_history.py) · [Retour au guide](../../README.md) · [Étape suivante](./02-figer-le-fichier-bronze.md)
