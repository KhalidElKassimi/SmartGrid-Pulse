# 01. Ouvrir le CSV et les règles

## Qui fait le travail ?

Composer démarre un job Cloud Run. Ce job exécute [`clean_history.py`](../../../../batch/clean_history.py), le script qui nettoie le fichier historique.

Cloud Run lance ce programme pour le lot, puis le job s’arrête. Composer organise le travail et attend le résultat ; il ne nettoie pas lui-même chaque ligne.

## De quoi le script a-t-il besoin ?

- Du **CSV** : un fichier texte dont les lignes contiennent les données d’électricité et de météo.
- Du fichier **YAML** [`quality_rules.yaml`](../../../../batch/quality_rules.yaml) : un fichier texte qui décrit les colonnes attendues et les règles à respecter.

Composer donne l’adresse de la copie du CSV, pas celle du fichier original. **Pourquoi ?** La copie garde le contenu choisi pour le lot, même si le fichier original change ensuite.

Dans Cloud Storage, la copie a la forme `gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/bronze/date=<DATE_SOURCE>/input.csv`. Les règles utilisées par le job sont une copie publiée depuis [`batch/quality_rules.yaml`](../../../../batch/quality_rules.yaml), sous `gs://smartgrid-pulse-v2-aya-batch-work/assets/<REVISION>/quality_rules.yaml`. Les éléments entre `<...>` varient selon le lot et la version des fichiers techniques.

Le script télécharge le CSV dans le programme, puis utilise Spark pour le lire. Spark est l’outil qui traite les lignes du fichier.

Plus précisément, le job télécharge `input.csv` dans un dossier temporaire de son exécution Cloud Run et lit les règles depuis Cloud Storage. Le dossier temporaire ne sert pas de sauvegarde durable : les résultats seront ensuite envoyés dans le bucket de travail.

Exemple : le CSV contient une ligne pour l’Espagne à 08 h avec `25200` dans la colonne de charge. Le YAML indique comment lire chaque colonne et quelles valeurs accepter. Sans les règles, le programme ne saurait pas distinguer une ligne valide d’une ligne incorrecte.

## Premier contrôle : les noms des colonnes

Le script compare les noms et leur ordre avec le YAML. Par exemple, si les règles attendent `timestamp_utc` puis `country_code`, mais que le CSV les présente dans l’ordre inverse, le job s’arrête.

**Pourquoi ?** Il ne doit pas deviner comment interpréter un fichier dont la structure est différente de celle attendue.

Les règles précisent aussi, par exemple :

- `country_code` est obligatoire et doit valoir `ES` ;
- `generation_mw` est un nombre qui ne peut pas être négatif quand il est renseigné ;
- le pays et l’heure désignent ensemble une mesure.

Le script passe ensuite au contrôle de chaque ligne. Si un manifeste complet existe déjà pour ce lot, il peut éviter de refaire le travail.

## Que regarder dans la table de suivi ?

Le script n’écrit pas une ligne pour cette lecture. Après le job, Composer écrit dans `ops_smartgrid.pipeline_runs` :

- `pipeline_name = load_history`, `step = clean_history`, avec le `run_id` du lot ;
- `SUCCEEDED` si le manifeste a été vérifié ; `FAILED` en cas d’erreur si le suivi peut être écrit ;
- `gcs_uri` indique le dossier de sortie ; `error_message` peut expliquer l’échec.

Pour une erreur de format, consulte aussi les logs du job Cloud Run.

[Voir les règles](../../../../batch/quality_rules.yaml) · [Retour au guide](../../README.md) · [Étape suivante](./02-normaliser-et-controler-les-lignes.md)
