# 03. Donner les résultats à Composer

## Quels fichiers sont produits ?

Le script [`clean_history.py`](../../../../batch/clean_history.py) range les résultats dans Cloud Storage :

| Dossier | Contenu | Utilité |
| --- | --- | --- |
| `normalized` | Lignes après conversion des valeurs. | Voir le résultat avant les contrôles. |
| `accepted` | Lignes valides, au format Parquet. | Les charger dans la table de travail BigQuery. |
| `rejects` | Lignes rejetées et leurs motifs, au format JSON. | Comprendre et corriger les erreurs. |

Parquet est un format de fichier adapté aux tables ; JSON est un format texte où les noms sont associés à leurs valeurs. Les résultats sont rangés par date de la ligne quand elle est disponible. S’il n’y a aucun rejet, le job n’a pas de fichier de rejet à écrire.

Ces dossiers se trouvent dans le dossier de sortie du lot, dans Cloud Storage. Le chemin exact est indiqué par `output_uri` dans le manifeste : il contient aussi un identifiant de tentative. **Pourquoi ?** Si une tentative est interrompue, ses fichiers ne sont pas mélangés avec ceux d’une autre.

Voici la forme des adresses ; les éléments entre `<...>` sont propres au lot et à l’exécution :

```text
gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/attempts/<EXECUTION>/normalized/
gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/attempts/<EXECUTION>/accepted/
gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/attempts/<EXECUTION>/rejects/
gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/manifest.json
```

Le manifeste est au niveau du lot, tandis que les fichiers de données sont dans le dossier d’une exécution Cloud Run. Un dossier de sortie peut être absent s’il n’y a aucune ligne correspondante. Composer lit `output_uri` dans le manifeste, puis charge les fichiers `accepted` et `rejects` dans les tables Staging.

## À quoi sert le manifeste ?

Après avoir envoyé les fichiers, le job écrit un petit bilan appelé **manifeste**. Il contient notamment :

- `run_id` : le lot concerné ;
- `output_uri` : l’adresse du dossier de résultats ;
- `rows_accepted`, `rows_rejected` et `duplicate_rows` : les nombres du bilan.

Par exemple, pour trois lignes dont une bonne, une invalide et un doublon : `1` acceptée, `1` rejetée et `1` doublon. Le job vérifie que les nombres correspondent au total lu.

**Pourquoi écrire le manifeste en dernier ?** Composer attend ce bilan avant de charger les fichiers. Si l’envoi s’arrête au milieu, il ne prend pas une sortie incomplète pour un résultat terminé.

Chaque tentative a son propre dossier. Le premier manifeste complet sert de référence pour le lot.

## Que regarder dans la table de suivi ?

Le script n’écrit pas directement dans la table de suivi. Après avoir lu le manifeste, Composer écrit dans `ops_smartgrid.pipeline_runs` :

- `pipeline_name = load_history`, `step = clean_history` et le `run_id` du lot ;
- `SUCCEEDED`, les compteurs et `gcs_uri`, qui indique le dossier de sortie, pas le fichier manifeste ;
- `metrics`, qui contient le rapport, la version des règles et l’exécution Cloud Run.

En cas d’erreur, Composer tente d’écrire `FAILED` et `error_message`. Ce succès ne signifie pas encore que Silver est chargé.

[Retour au guide](../../README.md) · [Suite chez Composer](../../composer/load_history/03-lancer-le-nettoyage-et-charger-staging.md)
