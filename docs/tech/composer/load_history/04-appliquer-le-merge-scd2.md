# 04. Mettre à jour Silver sans perdre l’ancienne valeur

## Qui lance la requête ?

**Composer** lance le travail : le code [`load_history.py`](../../../../batch/load_history.py) envoie la requête [`merge_silver.sql`](../../../../batch/merge_silver.sql) à **BigQuery**. C’est BigQuery qui exécute la requête et modifie la table Silver.

Une **requête SQL** est une instruction envoyée à BigQuery pour lire ou modifier des tables. La table de départ est `staging_smartgrid.batch_observations_clean`, remplie à l’étape précédente. La destination est `silver_smartgrid.energy_weather_clean`.

Composer lit aussi le fichier SQL depuis les ressources publiées dans Cloud Storage sous `gs://smartgrid-pulse-v2-aya-batch-work/assets/<REVISION>/merge_silver.sql`. Il transmet à BigQuery l’identifiant du lot et les compteurs du manifeste de nettoyage. Le fichier du dépôt permet de voir la requête ; BigQuery travaille sur les tables, pas directement sur le CSV.

## Exemple : une correction

Silver contient déjà une mesure pour l’Espagne à 08 h : `25 000 MW`. Un nouveau fichier apporte `25 200 MW` pour ce même pays et cette même heure.

1. BigQuery compare la ligne reçue avec la ligne actuelle de Silver.
2. Il voit que la valeur a changé. Il marque l’ancienne version comme terminée.
3. Il ajoute `25 200 MW` comme nouvelle version actuelle.

| Version | Valeur | État après la correction |
| --- | --- | --- |
| Ancienne | `25 000 MW` | Terminée |
| Nouvelle | `25 200 MW` | Actuelle |

**Pourquoi garder l’ancienne ?** Si on veut savoir ce que la table contenait avant la correction, on peut encore retrouver `25 000 MW`. Le modèle utilise aussi cet historique pour relire Silver à un instant donné.

Cette façon de garder les anciennes versions s’appelle **SCD 2**. La requête qui compare et modifie les lignes utilise une opération appelée **MERGE**. Si les valeurs n’ont pas changé, elle n’ajoute pas de nouvelle version.

Dans Silver, `is_current` indique si une version est actuelle. `valid_from` et `valid_to` indiquent sa période de validité dans l’historique des corrections. **Attention :** cette période indique quand le projet connaissait cette version ; elle n’est pas l’heure de 08 h que la ligne décrit.

Dans notre exemple, si la correction est écrite à 02 h 05, l’ancienne version reçoit une fin de validité à 02 h 05 et la nouvelle commence à cet instant. La colonne `timestamp_utc` continue de désigner l’heure de 08 h décrite par les deux versions.

## Que se passe-t-il si le traitement redémarre ?

BigQuery valide ensemble les changements dans Silver et la ligne `merge_silver / SUCCEEDED`. Lors d’un nouvel essai, Composer peut retrouver cette confirmation et continuer avec le même instant d’écriture.

**Pourquoi ?** Cela évite de refaire une écriture déjà validée simplement parce que la suite du traitement a échoué.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = load_history` et le `run_id` du lot :

- `step = merge_silver`, `status = SUCCEEDED` : BigQuery a validé l’écriture. `snapshot_at` indique quand ; `rows_written` indique le nombre de nouvelles versions.
- `window_start` et `window_end` indiquent la période des mesures, avec une fin exclue. Les autres compteurs reprennent le bilan du nettoyage.
- `step = merge_job` : Composer ajoute son propre suivi quand il retrouve la confirmation du MERGE.
- En cas d’erreur, Composer tente d’écrire `merge_silver / FAILED` avec `error_message`.

Les raisons des rejets sont dans `ops_smartgrid.data_quality_rejects`, même si le lot ne contient aucune ligne valide.

[Retour au guide](../../README.md) · [Étape suivante](./05-sauvegarder-silver-et-confirmer-le-lot.md)
