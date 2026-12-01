# 03. Nettoyer le fichier et préparer les données

## Avant de commencer

Composer a gardé une copie du fichier du lot `batch-B`. Maintenant, il doit vérifier les lignes avant de les envoyer dans Silver.

La copie est dans `gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/bronze/date=<DATE_SOURCE>/input.csv`. Composer utilise cet emplacement comme entrée du nettoyage ; il ne demande pas au job de relire `b.csv` dans Bronze.

## 1. Composer lance le nettoyage

Composer démarre un **job Cloud Run**, c’est-à-dire un programme lancé pour faire un travail puis s’arrêter.

Ce job exécute le script [`clean_history.py`](../../../../batch/clean_history.py). C’est **ce script** qui lit le CSV, applique les règles, sépare les bonnes lignes des lignes rejetées et écrit les résultats.

**Pourquoi deux composants ?** Composer décide quand lancer et attendre le travail. Le script s’occupe du contenu du fichier.

Composer indique au script :

| Paramètre | Exemple de ce qu’il indique | Pourquoi ? |
| --- | --- | --- |
| `--input` | L’adresse de la copie du CSV. | Lire le fichier choisi pour `batch-B`. |
| `--rules` | L’adresse du fichier de règles. | Savoir quelles valeurs accepter. |
| `--output` | Le dossier des résultats. | Garder les fichiers de ce lot ensemble. |
| `--manifest` | L’adresse du fichier de bilan. | Retrouver les résultats et leurs nombres. |
| `--run-id` | `batch-B`. | Identifier le lot. |

Une adresse de fichier Cloud Storage commence par `gs://` et contient le nom du bucket, c’est-à-dire l’espace de stockage, puis le chemin du fichier. Composer transmet ces adresses au job : il ne lui envoie pas les lignes une par une.

Les règles proviennent du fichier du dépôt [`batch/quality_rules.yaml`](../../../../batch/quality_rules.yaml), publié par Terraform dans le bucket de travail sous `assets/<REVISION>/quality_rules.yaml`. `<REVISION>` identifie une version des fichiers techniques ; ce n’est pas le nom d’un dossier fixe à recopier.

Si le job échoue, Composer ne passe pas au chargement comme si tout allait bien.

## 2. Le script prépare trois résultats

Prenons un fichier avec trois lignes :

| Ligne | Résultat |
| --- | --- |
| Une mesure correcte. | Le script la garde dans le fichier des lignes acceptées. |
| Une mesure qui ne respecte pas les règles. | Il la met dans le fichier des rejets, avec la raison. |
| Une copie exacte de la première mesure. | Il la compte comme doublon, sans ajouter une deuxième fois la même ligne acceptée. |

Le script écrit aussi un **manifeste** : un petit fichier qui indique où sont les résultats et combien de lignes ont été lues, acceptées, rejetées ou comptées comme doublons.

Le manifeste du lot est `gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/manifest.json`. Sa propriété `output_uri` donne le dossier de l’exécution Cloud Run qui contient les sorties `accepted` et `rejects`. Il faut donc lire `output_uri` pour connaître le dossier précis ; les fichiers de résultats ne sont pas écrits directement dans le manifeste.

## 3. Composer charge les résultats dans Staging

Composer lit le manifeste et vérifie qu’il concerne bien `batch-B`. Il peut réutiliser un manifeste correct produit lors d’un essai précédent.

Puis il charge :

- les lignes acceptées dans `staging_smartgrid.batch_observations_clean` ;
- les rejets dans `staging_smartgrid.batch_quality_rejects`.

Pour cela, Composer lit les fichiers Parquet du dossier `accepted` et les fichiers JSON du dossier `rejects` indiqués par le manifeste, puis demande à BigQuery de les charger. Les fichiers restent dans Cloud Storage ; les tables Staging sont des copies de travail dans BigQuery.

**BigQuery** est le service Google qui stocke et interroge des tables. Une table ressemble à une feuille avec des lignes et des colonnes. **Staging**, c’est la zone de travail dans BigQuery. Ce n’est pas encore Silver. Elle permet de vérifier les données avant de modifier Silver.

Ces tables sont vidées puis remplies pour chaque lot. Composer traite donc les lots l’un après l’autre : sinon, un lot pourrait remplacer les données de travail d’un autre.

## 4. Composer vérifie les nombres

Si le manifeste annonce une ligne acceptée, Composer vérifie qu’une ligne a bien été chargée. Il fait aussi le contrôle pour les rejets.

**Pourquoi ?** Si le chargement est incomplet, les données ne doivent pas continuer vers Silver. Composer arrête alors l’étape. Si aucune ligne n’est valide, la requête Silver refusera ensuite le lot ; les raisons des rejets restent disponibles.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = load_history` et le `run_id` du lot :

| `step` | Ce que montre la ligne |
| --- | --- |
| `clean_history` | Le résultat du nettoyage : lignes lues, acceptées, rejetées et doublons. |
| `load_staging` | Le résultat du chargement et des contrôles dans Staging. |

Pour notre exemple, les compteurs indiquent `3` lignes lues, `1` acceptée, `1` rejetée et `1` doublon. `SUCCEEDED` indique un succès ; en cas d’erreur, Composer tente d’écrire `FAILED` avec `error_message`. `gcs_uri` indique le dossier des résultats.

Le détail des rejets est chargé dans Staging, puis enregistré dans `ops_smartgrid.data_quality_rejects` par la requête Silver. Un succès `load_staging` ne veut pas encore dire que Silver a été mis à jour.

[Voir Composer](../../../../batch/load_history.py) · [Voir le script de nettoyage](../../../../batch/clean_history.py) · [Comprendre le nettoyage en détail](../../cloud-run/smartgrid-batch-clean-history/01-lire-le-csv-et-le-yaml.md) · [Étape suivante](./04-appliquer-le-merge-scd2.md)
