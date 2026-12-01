# 02. Lancer l’entraînement

## Qui fait quoi ?

Composer démarre le job Cloud Run `smartgrid-train-price`. Ce job exécute [`train_price.py`](../../../../ml/train_price.py) pour préparer les données, entraîner le modèle et écrire un rapport.

Un **job Cloud Run** est un programme lancé pour un travail précis, qui s’arrête après ce travail. Composer décide quand le lancer et attend son résultat. Le **modèle** est le programme entraîné qui servira ensuite à faire des estimations.

L’ordre est le suivant :

1. Composer transmet au job la table BigQuery Silver, `snapshot_at` et les adresses de sortie dans Cloud Storage.
2. [`ml/train_price.py`](../../../../ml/train_price.py) lit les lignes Silver correspondant à cet instant et prépare les variables d’entrée.
3. Le job entraîne et évalue le candidat, puis écrit ses fichiers et `report.json` dans le bucket `smartgrid-pulse-v2-aya-ml`.
4. Composer lit ce rapport ; une étape suivante enregistre le candidat et décide s’il devient actif.

Le job lit la table Silver : il ne s’entraîne pas directement sur les fichiers Parquet de sauvegarde.

## À quoi sert le modèle ?

Le modèle sert à **estimer le prix de l’électricité en Espagne pour une heure donnée**. Le résultat est exprimé en euros par mégawattheure : `€/MWh`.

Par exemple, pour une mesure de **08 h**, le service IoT lui donne notamment :

- le prix annoncé la veille pour 08 h ;
- la consommation et la production d’électricité ;
- des informations météo, comme la température et le vent ;
- l’heure et le jour de la mesure.

Le modèle utilise ces informations pour estimer le prix de **08 h**, pas celui de 09 h. Le prix estimé est ensuite ajouté à la mesure IoT.

**Pourquoi utiliser plusieurs informations ?** Le prix peut varier selon la demande, la production, la météo et le moment de la journée. Le modèle apprend à utiliser ces informations ensemble.

## Quel modèle entraîne-t-on ?

Le job utilise **LightGBM**, un outil qui construit des modèles à partir de nombreux arbres de décision. Un arbre prend des décisions à partir des données : par exemple, il peut utiliser la température ou la consommation pour choisir comment estimer le prix.

Le résultat final combine **deux modèles LightGBM** :

1. Le premier estime la correction à apporter au prix annoncé la veille.
2. Le second estime directement le prix de l’heure.
3. Le programme fait la moyenne des deux prix obtenus.

Exemple **inventé** : le prix annoncé est de `50 €/MWh`. Le premier modèle propose une correction de `+4`, donc un prix de `54`. Le second estime `56`. Le prix final est la moyenne : **55 €/MWh**.

**Pourquoi deux modèles ?** Le premier part du prix annoncé ; le second cherche directement le prix. Le projet combine leurs résultats pour former une seule estimation.

## Sur quelles données apprend-il ?

Le job lit les mesures historiques de Silver :

| Période | Utilisation | Pourquoi ? |
| --- | --- | --- |
| **2015–2016** | Apprendre à partir des mesures et des prix réels connus. | Le modèle trouve des liens entre les informations et le prix. |
| **2017** | Tester les estimations en les comparant aux prix réels. | Ces heures n’ont pas servi à l’apprentissage ; elles permettent de mesurer les erreurs sur d’autres données. |

Composer lui donne notamment :

| Information | Pourquoi ? |
| --- | --- |
| La table Silver et `snapshot_at`. | Lire les données et les versions choisies. |
| Les adresses de sortie. | Savoir où écrire les fichiers du modèle et le rapport. |
| Le modèle déjà actif, s’il existe. | Comparer le candidat à ce modèle. |

`snapshot_at` n’est pas une année de données : c’est la date et l’heure auxquelles on choisit les versions Silver. Le job lit ensuite les lignes de 2015 à 2017 qui étaient valides à cet instant.

## Quels résultats a-t-on obtenus ?

Le rapport du **30 novembre 2026** contient les résultats d’un entraînement réel : **17 544 lignes** pour apprendre sur 2015–2016 et **8 760 lignes** pour tester sur 2017.

Pour chaque heure de 2017, le job compare le prix estimé au prix réel. Il résume les erreurs avec deux mesures :

- **MAE** : l’écart moyen entre les prix estimés et les prix réels, sans tenir compte du signe. Par exemple, une MAE de `4,90 €/MWh` signifie qu’en moyenne l’estimation s’écarte du prix réel de `4,90 €/MWh`.
- **RMSE** : une autre mesure de l’erreur, qui donne plus de poids aux gros écarts. Elle aide à voir si certaines estimations sont très éloignées du prix réel.

Pour les deux mesures, **plus le nombre est petit, mieux c’est**. Le tableau compare les résultats sur les mêmes heures de 2017 :

| Ce qu’on compare | MAE | RMSE |
| --- | ---: | ---: |
| Prix annoncé la veille | 9,46 €/MWh | 12,05 €/MWh |
| Ancien modèle actif : régression linéaire v1 | 5,95 €/MWh | 8,71 €/MWh |
| **Candidat : deux modèles LightGBM** | **4,90 €/MWh** | **8,10 €/MWh** |

**Que comprendre de ces chiffres ?** Sur l’ensemble des heures testées en 2017, le candidat LightGBM a fait moins d’erreurs que les deux références selon ces deux mesures. Il a donc été approuvé. La documentation du déploiement indique qu’il a été enregistré sous la version `smartgrid-price-h@2`.

Cela ne veut pas dire qu’il est meilleur pour **chaque heure ou chaque mois** : la décision utilise les scores globaux. Les résultats d’un autre entraînement peuvent être différents.

Ces chiffres ont été arrondis à deux décimales. Le rapport complet contient aussi les résultats par mois :

```text
gs://smartgrid-pulse-v2-aya-ml/ml_training/date=2026-11-30/run=fea4756ea1c7c722a1690576/report.json
```

Il peut être lu, si tu as accès au projet, avec :

```powershell
gcloud storage cat "gs://smartgrid-pulse-v2-aya-ml/ml_training/date=2026-11-30/run=fea4756ea1c7c722a1690576/report.json"
```

[Voir les résultats et le déploiement documentés](../../../etapes/4-entrainer-et-versionner-le-modele-de-prix.md) · [Comprendre le calcul des deux modèles](../../cloud-run/smartgrid-train-price/03-entrainer-et-evaluer-les-composants.md)

## Quand un candidat est-il approuvé ?

Le job compare le candidat au prix annoncé la veille et au modèle actif, s’il existe. Pour **chacune** de ces références :

1. La MAE du candidat doit être **strictement plus petite**.
2. Sa RMSE doit être **plus petite ou égale**.

**Pourquoi comparer ?** Entraîner un nouveau modèle ne garantit pas qu’il soit meilleur. Composer enregistre le candidat, puis ne l’active que s’il est approuvé.

## Composer attend le résultat

Cloud Run répond d’abord que le travail a été lancé. Cela ne veut **pas** encore dire qu’il a réussi. Composer vérifie régulièrement si le job est terminé, puis lit son rapport.

**Pourquoi vérifier le rapport ?** Il doit porter le même `snapshot_at` que l’essai choisi. Un rapport pour 02 h 10 ne convient pas à un essai prévu pour 02 h 05.

Si le rapport complet existe déjà lors d’une reprise, Composer peut le réutiliser. Si le job échoue ou dépasse le délai prévu, Composer signale l’erreur.

Pour un essai, le rapport est rangé à une adresse de la forme `gs://smartgrid-pulse-v2-aya-ml/ml_training/date=<DATE>/run=<TRIAL_ID>/report.json`. `<DATE>` et `<TRIAL_ID>` dépendent de l’essai ; `gcs_uri` dans le suivi donne l’adresse exacte.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = train_model`, le `run_id` du passage Airflow et `step = spark_train` :

- `SUCCEEDED` : le rapport a été trouvé et vérifié.
- `snapshot_at` : instant choisi dans Silver ; `rows_read` : lignes d’apprentissage et de validation.
- `gcs_uri` : adresse du rapport ; `metrics` : son contenu et l’identifiant de l’essai. Par exemple, `metrics.metrics.candidate.mae` contient la MAE du candidat et `metrics.approved` indique s’il a été approuvé.
- `FAILED` et `error_message` : le job ou la lecture du rapport a échoué, si le suivi a pu être écrit.

Pour le détail d’un calcul en erreur, consulte les logs Cloud Run. Cette ligne ne dit pas encore que le modèle est actif : cherche ensuite `step = release_model` et la décision `PROMOTE_CANDIDATE`.

[Voir Composer](../../../../ml/train_model.py) · [Comprendre le job](../../cloud-run/smartgrid-train-price/01-lire-les-versions-silver.md) · [Étape suivante](./03-enregistrer-et-activer-un-modele.md)
