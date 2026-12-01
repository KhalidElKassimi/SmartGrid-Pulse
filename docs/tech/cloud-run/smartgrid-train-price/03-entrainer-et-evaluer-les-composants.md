# 03. Entraîner et tester le modèle

## 1. Apprendre sur une partie des données

Le job utilise les mesures de **2015 et 2016** pour entraîner le modèle. Il utilise ensuite **2017** pour le tester.

Les lignes viennent de la table BigQuery Silver, après sélection des versions à `snapshot_at` et préparation des variables. Le job [`ml/train_price.py`](../../../../ml/train_price.py) sépare ces lignes selon leur `timestamp_utc` : avant le 1er janvier 2017 pour l’apprentissage, puis du 1er janvier 2017 au 1er janvier 2018 exclu pour le test.

**Pourquoi séparer les années ?** Le test doit utiliser des heures que le modèle n’a pas vues pendant son apprentissage. Le job exige au moins 1 000 lignes dans chaque groupe.

## 2. Combiner deux calculs

Le job entraîne deux modèles avec LightGBM, un outil d’apprentissage :

1. Le premier estime la correction à apporter au prix annoncé la veille.
2. Le second estime directement le prix.
3. Le résultat final est la moyenne des deux prix obtenus.

Exemple : le prix annoncé est `50 €/MWh`. Le premier modèle propose une correction de `+4`, donc un prix de `54`. Le second propose `56`. La moyenne donne **55 €/MWh**.

LightGBM construit des modèles à partir de nombreux **arbres de décision** : chaque arbre utilise les informations de la ligne pour participer à une estimation. Le premier modèle apprend un **résidu**, c’est-à-dire l’écart entre le prix réel et le prix annoncé ; le second apprend directement le prix réel.

Les exemples récents ont plus de poids pendant l’apprentissage. **Pourquoi ?** Le job leur donne plus d’importance pour construire les modèles.

## 3. Mesurer les erreurs

Pour chaque heure de 2017, le job compare le prix estimé au prix réel de cette même heure. Si l’estimation est `55` et le prix réel `58`, l’écart est `3 €/MWh`.

Il résume les erreurs avec deux nombres :

- **MAE** : la moyenne des écarts, sans tenir compte de leur signe.
- **RMSE** : une autre mesure qui pénalise davantage les gros écarts.

Plus ces scores sont bas, moins les estimations s’écartent des prix réels.

Par exemple, une MAE de `4,90 €/MWh` signifie que, sur les lignes du test, l’écart absolu entre l’estimation et le prix réel est en moyenne de `4,90 €/MWh`. La RMSE tient davantage compte des gros écarts. [Voir les résultats réels de l’entraînement documenté](../../composer/train_model/02-lancer-et-suivre-le-job-ml.md).

## 4. Décider si le candidat peut être activé

Le candidat doit avoir un MAE **strictement inférieur** et un RMSE **inférieur ou égal** à ceux de chaque référence disponible : le prix annoncé la veille et, s’il existe, le modèle actif.

| Comparaison fictive | MAE | RMSE |
| --- | --- | --- |
| Prix annoncé la veille | 9 | 12 |
| Modèle actif | 6 | 9 |
| Candidat | 5 | 8 |

Ici, le candidat passe les deux comparaisons. Avec un RMSE de `10`, il échouerait face au modèle actif, même avec un meilleur MAE.

Le job vérifie aussi que le fichier destiné à l’IoT reproduit les résultats LightGBM à une précision de `0,000001`. **Pourquoi ?** L’IoT doit utiliser le modèle calculé, sans changement de résultat important.

Pour cette vérification, le job compare le résultat de LightGBM avec celui obtenu à partir du modèle exporté en JSON et du code [`ml/price_predictor.py`](../../../../ml/price_predictor.py). Si la différence maximale dépasse le seuil, il arrête le job au lieu de publier un rapport de réussite.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = train_model`, `step = spark_train` et le `run_id` Airflow.

Après succès, `gcs_uri` indique le rapport ; `metrics` contient les volumes, les scores globaux et mensuels, et `approved`. En cas d’échec, Composer tente d’écrire `FAILED` et `error_message`. La décision d’activation est suivie plus tard par `release_model`.

[Voir le job](../../../../ml/train_price.py) · [Retour au guide](../../README.md) · [Étape suivante](./04-sauvegarder-les-artefacts-et-le-rapport.md)
