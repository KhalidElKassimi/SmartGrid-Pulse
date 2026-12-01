# 03. Enregistrer le modèle et décider de l’utiliser

## Un modèle entraîné n’est pas forcément utilisé

Le job produit un **candidat** : un modèle qui vient d’être entraîné. Son rapport indique s’il a réussi les comparaisons demandées.

Composer fait ensuite deux choses différentes :

1. Il enregistre le candidat dans le **registre des modèles**, même s’il est refusé. **Pourquoi ?** Pour garder une trace des versions essayées.
2. Il change le fichier `ml_release/current.json` seulement si le candidat est approuvé. Ce fichier indique au service IoT quel modèle utiliser.

Le registre conserve les informations sur les versions ; il ne signifie pas que toutes ces versions sont utilisées. Pour le projet configuré, le fichier que le service IoT consulte est :

```text
gs://smartgrid-pulse-v2-aya-ml/ml_release/current.json
```

Il contient notamment `model_version` et `predictor_uri`, l’adresse du fichier que le service charge pour calculer les prix. **Pourquoi un fichier séparé ?** Il indique au service quelle version utiliser sans lui demander de choisir parmi tous les candidats.

Composer récupère `artifact_uri`, `predictor_uri` et `approved` dans `report.json`, produit par le job d’entraînement :

1. Il utilise `artifact_uri` pour enregistrer le candidat dans **Vertex AI Model Registry**, le registre Google des versions de modèles.
2. Il lit `approved` pour décider s’il peut changer le modèle actif.
3. Si le candidat est approuvé, il écrit sa version et son `predictor_uri` dans `current.json`. Sinon, il ne remplace pas le fichier actif existant.

Le registre permet de retrouver les versions enregistrées. Pour le calcul IoT dans ce code, c’est l’adresse présente dans `current.json` qui permet au service de charger le fichier du modèle.

## Exemple avec deux versions

La version 1 est active. Un nouvel entraînement produit la version 2.

| Résultat du candidat | Ce que fait Composer |
| --- | --- |
| Version 2 approuvée. | Il met `current.json` à jour vers la version 2 : `PROMOTE_CANDIDATE`. |
| Version 2 refusée, version 1 déjà active. | Il garde la version 1 : `KEEP_ACTIVE`. |
| Version 2 refusée, aucun modèle actif. | Aucun modèle n’est activé : `NO_APPROVED_MODEL`. |

**Pourquoi ne pas changer de modèle à chaque entraînement ?** Un nouveau candidat peut être moins bon que celui déjà utilisé.

Lors d’une reprise, Composer cherche l’identifiant de l’essai dans le registre pour retrouver une version déjà enregistrée. Il peut ensuite terminer la décision d’activation.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = train_model` et le `run_id` Airflow :

- `step = register_model` : `SUCCEEDED` indique que le candidat est enregistré ; `model_version` donne sa version.
- `step = release_model` : `SUCCEEDED` indique que la décision a été appliquée ; regarde `metrics.decision` pour savoir laquelle.
- `gcs_uri` pointe vers les fichiers ou le rapport selon l’étape. En cas d’erreur, Composer tente d’écrire `FAILED` avec `error_message`.

Attention : la version indiquée dans la ligne de décision est celle du **candidat**. Si celui-ci est refusé, elle n’est pas forcément la version encore active. Pour connaître cette dernière, lis `current.json`.

[Voir Composer](../../../../ml/train_model.py) · [Retour au guide](../../README.md) · [Étape suivante](./04-lire-le-monitoring-ml.md)
