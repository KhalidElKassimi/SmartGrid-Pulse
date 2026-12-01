# 04. Estimer le prix de la ligne IoT

## Que cherche-t-on ?

La ligne IoT donne par exemple l’heure, le pays, la charge et la météo. Le projet veut y ajouter un prix de l’électricité pour **cette même heure**, en `€/MWh` : euros par mégawattheure.

Un **modèle** est ici un programme qui a appris à estimer un prix à partir d’anciennes lignes dont le prix réel était connu. Le service [`iot/service.py`](../../../../iot/service.py) lui donne les champs de la nouvelle ligne et récupère son estimation.

À ce moment, la ligne préparée a été écrite dans Staging. Le service dispose encore de cette ligne préparée dans son programme : il utilise ses valeurs pour la prédiction, sans relire la table Staging.

## Quel modèle est utilisé ?

Le service lit le fichier suivant dans Cloud Storage :

```text
gs://smartgrid-pulse-v2-aya-ml/ml_release/current.json
```

Ce fichier JSON indique la version approuvée et l’adresse `predictor_uri` du fichier du modèle. Le bucket `smartgrid-pulse-v2-aya-ml` garde les fichiers du modèle ; le bucket `smartgrid-pulse-v2-aya-iot` garde les fichiers de traitement des lignes IoT.

L’enchaînement est le suivant :

1. Le service cherche d’abord si `prediction.json` existe déjà pour cet événement.
2. S’il n’existe pas, il lit `current.json` pour obtenir `model_version` et `predictor_uri`.
3. Il lit le fichier du modèle à l’adresse `predictor_uri`, puis appelle le calcul défini dans [`ml/price_predictor.py`](../../../../ml/price_predictor.py) avec les valeurs de la ligne préparée.
4. Il enregistre le résultat dans `prediction.json` avant de continuer vers Silver.

Si `prediction.json` existe déjà, le service le réutilise : il n’a pas besoin de recalculer la prédiction pour cette reprise.

**Pourquoi ne pas prendre simplement le dernier modèle entraîné ?** Un modèle peut avoir été entraîné mais refusé après comparaison. Le fichier actif pointe vers celui qui a été approuvé.

## Exemple pour 08 h avec le modèle LightGBM décrit dans le projet

La ligne reçue décrit **08 h**. Son prix annoncé la veille est `50 €/MWh`. Pour illustrer le calcul du modèle LightGBM, prenons ces valeurs fictives :

1. Le modèle calcule un premier prix : `50 + 4 = 54`.
2. Son deuxième calcul donne `56`.
3. La moyenne donne **55 €/MWh**, pour cette même heure de 08 h.

Le service utilise la version indiquée dans `current.json`. Si une autre version compatible est active, son mode de calcul peut être différent.

Le service enregistre le prix, l’heure du calcul et la version du modèle dans `prediction.json`. Pour notre ligne fictive, le chemin est :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_predictions/date=2018-01-03/event=evt-exemple-0800/prediction.json
```

Le JSON contient notamment `electricity_price_eur_mwh`, `model_version` et `predicted_at`. L’heure de la ligne est 08 h en 2018 ; `predicted_at` indique quand le service a fait le calcul.

Le nom `electricity_price_eur_mwh` désigne ici le résultat **estimé**, pas un prix réel reçu d’un compteur. Le service prend ensuite ce résultat et les valeurs de la ligne préparée pour demander l’écriture dans Silver.

**Pourquoi garder ce fichier ?** Si le message doit être repris et qu’un autre modèle est devenu actif entre-temps, le service retrouve le prix déjà calculé pour cet événement.

Si aucun modèle actif n’est disponible pour le premier calcul, le service signale une erreur technique : il ne fabrique pas un prix par défaut.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = iot_process`, `step = predict_price` et l’`event_id` :

- `SUCCEEDED` : la prédiction a été calculée ou retrouvée.
- `model_version` : version utilisée ; `gcs_uri` : adresse de `prediction.json`.
- Le prix lui-même est dans le JSON, pas dans la ligne de suivi.
- Si le calcul échoue, le service tente `process_event / FAILED` avec `error_message`.

[Voir le service](../../../../iot/service.py) · [Comprendre les deux calculs](../smartgrid-train-price/03-entrainer-et-evaluer-les-composants.md) · [Étape suivante](./05-fusionner-la-mesure-dans-silver.md)
