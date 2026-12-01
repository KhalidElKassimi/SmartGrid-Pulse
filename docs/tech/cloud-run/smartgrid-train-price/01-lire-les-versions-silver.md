# 01. Lire les bonnes lignes de Silver

## Ce que reçoit le job

Composer donne au job d’entraînement l’adresse de la table Silver et un instant nommé `snapshot_at`. Le job lit les mesures historiques de 2015 à 2017, avec un prix réel et un prix annoncé la veille.

Le job exécute [`ml/train_price.py`](../../../../ml/train_price.py). Il lit `silver_smartgrid.energy_weather_clean` dans BigQuery, le service de tables du projet. Une ligne décrit un pays et une heure ; son prix réel est la réponse connue que le modèle va apprendre à estimer.

Composer transmet le nom de cette table et `snapshot_at` au job. Pour lire les données, le job utilise la requête [`ml/training_rows.sql`](../../../../ml/training_rows.sql), présente dans le paquet du job. BigQuery lui renvoie uniquement les lignes `source = BATCH` de la période 2015–2017, avec un prix réel et un prix annoncé la veille non vides.

Le job ne lit donc pas les messages IoT ni les fichiers de sauvegarde Silver pour cet apprentissage. Il utilise les lignes historiques présentes dans la table BigQuery.

**Pourquoi le prix réel ?** Le modèle en a besoin comme réponse à apprendre. Le prix annoncé la veille sert d’entrée et de point de comparaison.

## Pourquoi donner un instant ?

Une mesure peut avoir été corrigée. Silver garde l’ancienne et la nouvelle version.

| Version de la mesure de 2017 | Quand est-elle valable ? |
| --- | --- |
| `25 000 MW` | Avant la correction de 02 h 05. |
| `25 200 MW` | À partir de la correction de 02 h 05. |

Si Composer choisit `snapshot_at = 02 h 05`, le job prend `25 200 MW`, pas les deux lignes. La date de mesure est en 2017 ; 02 h 05 est l’heure de la correction, pas l’heure de la mesure.

Silver conserve ces versions grâce à `valid_from` et `valid_to`, qui indiquent quand chaque version était valable. **Pourquoi lire ces dates ?** Elles permettent de choisir la version connue à `snapshot_at`, même après une nouvelle correction.

**Pourquoi ne pas simplement prendre la valeur actuelle ?** Une autre correction pourrait arriver avant une reprise. Avec le même instant, le job retrouve la même version.

Le job vérifie aussi qu’il ne trouve pas deux versions valides pour le même pays et la même heure. Sinon, il s’arrête au lieu de compter deux fois la mesure.

Après cette lecture, le job transmet les valeurs des lignes sélectionnées au code de préparation des variables. C’est cette préparation, puis la séparation entre apprentissage et validation, qui permettent d’entraîner le modèle.

## Que regarder dans la table de suivi ?

La lecture seule n’a pas de `step` séparé. Après le job, Composer écrit `pipeline_name = train_model`, `step = spark_train` dans `ops_smartgrid.pipeline_runs`.

En cas de succès, `snapshot_at` indique l’instant choisi, `rows_read` le nombre total de lignes utilisées pour apprendre et valider, et `gcs_uri` l’adresse du rapport. En cas d’échec, Composer tente d’écrire `FAILED` avec `error_message`.

[Voir la requête](../../../../ml/training_rows.sql) · [Voir le job](../../../../ml/train_price.py) · [Retour au guide](../../README.md) · [Étape suivante](./02-preparer-les-variables-du-modele.md)
