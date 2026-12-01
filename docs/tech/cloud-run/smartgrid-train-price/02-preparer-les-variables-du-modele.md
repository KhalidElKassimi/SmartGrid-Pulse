# 02. Préparer les informations pour le modèle

## Que cherche-t-on à prévoir ?

Le modèle doit estimer le **prix de l’heure de la mesure**. Pour apprendre, il reçoit des exemples dont le prix réel est déjà connu.

Une **variable**, ou *feature*, est une information fournie au modèle, généralement sous forme de nombre. La **cible** est la valeur qu’il doit apprendre à estimer : ici, le prix réel de l’heure.

Le job [`ml/train_price.py`](../../../../ml/train_price.py) reçoit les lignes de la requête Silver, puis appelle le code partagé [`ml/price_predictor.py`](../../../../ml/price_predictor.py) pour construire ces variables. Ce second fichier est du code Python dans le dépôt ; ce n’est ni le fichier du modèle entraîné ni une table BigQuery.

Prenons une heure fictive :

| Information | Valeur | Utilité |
| --- | --- | --- |
| Prix réel | `55 €/MWh` | La réponse que le modèle cherche à apprendre. |
| Prix annoncé la veille | `50 €/MWh` | Une information disponible pour estimer le prix. |
| Charge et prévision de charge | `25 200` et `25 000 MW` | Décrire la consommation et sa prévision. |
| Températures minimale et maximale | `8` et `12 °C` | Décrire la météo. |

## Pourquoi calculer d’autres nombres ?

Le programme prépare aussi des **variables**, c’est-à-dire des nombres donnés au modèle :

- `25 200 − 25 000 = 200 MW` : écart entre la charge et sa prévision ;
- `12 − 8 = 4 °C` : écart entre les deux températures ;
- d’autres nombres pour représenter l’heure, le jour et la saison.

Ces nombres donnent au modèle des informations utiles sans lui demander de deviner lui-même tous les écarts.

Dans l’exemple, les informations sur la charge, la météo et le prix annoncé sont les entrées. `55 €/MWh` est la réponse connue pendant l’entraînement. Quand une ligne IoT arrive, le modèle utilise les entrées disponibles pour estimer cette réponse.

Pour l’heure, le code utilise notamment sinus et cosinus. Cela représente les heures comme un cercle : **23 h est proche de minuit**, même si les nombres `23` et `0` semblent éloignés.

Le résultat est une série de nombres par ligne. Le job utilise ceux des années 2015–2016 pour apprendre et ceux de 2017 pour tester le candidat. Il conserve aussi les variables préparées en fichiers Parquet sous `gs://smartgrid-pulse-v2-aya-ml/ml_features/date=<DATE>/attempt=<EXECUTION>/`. L’adresse exacte est dans `features_uri` du rapport.

## Et quand un message IoT arrive ?

Le service IoT utilise le même code de préparation que l’entraînement. **Pourquoi ?** Le modèle doit recevoir les mêmes informations, dans le même ordre, quand il apprend et quand il estime un prix. Si une valeur facultative manque, elle reste absente pour le calcul prévu par le modèle.

## Que regarder dans la table de suivi ?

Il n’y a pas de `step` séparé pour ces calculs. Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = train_model` et `step = spark_train` :

- `SUCCEEDED` signifie que Composer a récupéré le rapport du job complet ;
- `gcs_uri` indique le rapport ; `metrics.features_uri` indique où trouver les variables préparées ;
- en cas d’échec, Composer tente d’écrire `FAILED` et `error_message`.

[Voir le code partagé](../../../../ml/price_predictor.py) · [Retour au guide](../../README.md) · [Étape suivante](./03-entrainer-et-evaluer-les-composants.md)
