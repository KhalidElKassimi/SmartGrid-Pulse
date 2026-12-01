# 04. Comment le programme Gold est lancé

## Qui fait quoi ?

Le DAG `publish_gold` est une suite d’étapes gérée par Airflow, dans Cloud Composer. Il contient une tâche appelée `publish`.

1. La configuration prévoit qu’Airflow lance cette tâche toutes les **cinq minutes**.
2. La tâche lit le fichier SQL et l’envoie à BigQuery.
3. BigQuery cherche les sauvegardes prêtes, met à jour Gold et écrit les confirmations.

Le fichier du DAG est [`gold/publish_gold.py`](../../../../gold/publish_gold.py). Au lancement, il télécharge le SQL déployé sous `data/smartgrid_gold/publish_gold.sql` dans le bucket Composer, puis l’envoie à BigQuery. C’est BigQuery qui exécute les lectures et écritures décrites dans les fiches précédentes.

**Pourquoi toutes les cinq minutes ?** Les événements IoT arrivent au fil de l’eau. Gold n’a pas besoin d’attendre le traitement batch du lendemain pour les prendre en compte.

Un seul passage est actif à la fois. Cela évite que deux passages essaient de traiter les mêmes sauvegardes en même temps.

Lors de la dernière vérification, l’environnement Composer n’existait plus. L’horaire est donc le fonctionnement **prévu par le code**, pas la preuve que la publication automatique tourne actuellement.

## Un DAG vert veut-il dire que ma ligne est dans Gold ?

Pas forcément. Si aucune sauvegarde n’attend, la tâche peut finir correctement sans modifier Gold.

Pour vérifier un événement précis, cherche son reçu `publish_backup / SUCCEEDED`, par exemple avec `run_id = iot__evt-exemple-0800`.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, filtre `pipeline_name = publish_gold` :

- `step = publish` : le bilan du passage. `status` peut être `SUCCEEDED`, `SKIPPED` ou `FAILED`.
- `step = publish_backup` : le résultat pour une sauvegarde précise.
- Pour `publish`, `metrics.backups_published` donne le nombre de sauvegardes traitées. `rows_read` compte les lignes Silver lues ; `rows_written` compte les lignes de faits modifiées.
- En cas d’erreur, le programme essaie de renseigner `error_message`.

[Voir le DAG](../../../../gold/publish_gold.py) · [Voir le SQL](../../../../gold/publish_gold.sql) · [Retour au guide](../../README.md) · [Revenir au début de Gold](./01-selectionner-les-sauvegardes-confirmees.md)
